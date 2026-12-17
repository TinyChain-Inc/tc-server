use std::sync::Arc;

use aes_gcm_siv::{Aes256GcmSiv, Key, KeyInit};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use destream::{de, en};
use futures::StreamExt;
use tc_error::{TCError, TCResult};
use tc_ir::TxnId;
use tc_value::Value;

use super::{
    Replica,
    crypto::{decrypt, encrypt_with_key},
};
use crate::auth::{Actor, AuthContext, KeyringActorResolver, RjwtTokenVerifier};

const MAX_BOOTSTRAP_MESSAGE_BYTES: usize = 1024 * 1024;

type EncryptedMessage = (Arc<[u8]>, Arc<[u8]>);

pub(crate) fn encrypted_body(nonce: Vec<u8>, ciphertext: Vec<u8>) -> Value {
    Value::Tuple(vec![nonce.into(), ciphertext.into()])
}

pub(crate) fn encrypted_fields(value: Value) -> TCResult<EncryptedMessage> {
    if let Value::Tuple(fields) = value
        && let Ok([Value::Bytes(nonce), Value::Bytes(ciphertext)]) = <[Value; 2]>::try_from(fields)
    {
        Ok((nonce, ciphertext))
    } else {
        Err(TCError::bad_request(
            "expected an encrypted nonce and ciphertext",
        ))
    }
}

pub(crate) fn parse_psk_keys(values: &[String]) -> tc_error::TCResult<Vec<Key<Aes256GcmSiv>>> {
    values
        .iter()
        .map(|value| {
            let raw = hex::decode(value.trim()).map_err(|_| {
                TCError::bad_request("invalid PSK: expected hex-encoded 32-byte key")
            })?;
            let raw: [u8; 32] = raw
                .try_into()
                .map_err(|_| TCError::bad_request("invalid PSK: expected 32-byte key"))?;
            Ok(raw.into())
        })
        .collect()
}

pub(crate) struct ReplicationIssuer {
    authority: std::sync::Arc<crate::ProtocolAuthority>,
    keys: Vec<Key<Aes256GcmSiv>>,
    keyring: KeyringActorResolver,
}

impl ReplicationIssuer {
    pub(crate) fn new(
        authority: std::sync::Arc<crate::ProtocolAuthority>,
        keys: Vec<Key<Aes256GcmSiv>>,
        keyring: KeyringActorResolver,
    ) -> tc_error::TCResult<Self> {
        let signer_public = authority.verifying_key();
        let signer_id = authority.actor_id().to_string();
        keyring.insert(
            authority.host().clone(),
            Actor::with_verifying_key(signer_id, signer_public),
        )?;

        Ok(Self {
            authority,
            keys,
            keyring,
        })
    }

    #[cfg(any(feature = "http-client", test))]
    pub(crate) fn self_identity(&self, endpoint: String) -> tc_error::TCResult<Replica> {
        Replica::new(
            endpoint,
            self.authority.host().clone(),
            self.authority.actor_id().to_owned(),
            self.authority.verifying_key(),
        )
    }

    pub(crate) fn register_peer_identity(&self, identity: &Replica) -> tc_error::TCResult<()> {
        let actor = Actor::with_verifying_key(
            identity.actor_id().to_owned(),
            identity.verifying_key().clone(),
        );

        self.keyring.insert(identity.host().clone(), actor)
    }

    // Isolate candidate keys until the transaction accepts the signed role and host policy.
    async fn verify_peer(&self, peer: &Replica, token: String) -> tc_error::TCResult<AuthContext> {
        let keys = KeyringActorResolver::default();
        keys.insert(
            peer.host().clone(),
            Actor::with_verifying_key(peer.actor_id().to_owned(), peer.verifying_key().clone()),
        )?;

        keys.insert(
            self.authority.host().clone(),
            Actor::with_verifying_key(
                self.authority.actor_id().to_owned(),
                self.authority.verifying_key(),
            ),
        )?;

        RjwtTokenVerifier::new(std::sync::Arc::new(keys))
            .verify(token)
            .await
    }

    fn decrypt_with_key(
        &self,
        nonce: &[u8],
        ciphertext: &[u8],
    ) -> tc_error::TCResult<(Vec<u8>, Key<Aes256GcmSiv>)> {
        for key in &self.keys {
            let cipher = Aes256GcmSiv::new(key);
            if let Ok(plaintext) = decrypt(&cipher, nonce, ciphertext) {
                return Ok((plaintext, *key));
            }
        }

        Err(TCError::bad_request("unable to decrypt replication path"))
    }

    pub(crate) async fn open_request(
        &self,
        txn_id: TxnId,
        nonce: &[u8],
        ciphertext: &[u8],
    ) -> tc_error::TCResult<(pathlink::Link, Key<Aes256GcmSiv>, Replica, AuthContext)> {
        let (payload, key) = self.decrypt_with_key(nonce, ciphertext)?;
        let (resource, received_txn_id, endpoint, host, actor_id, algorithm, public_key_b64, token): (
            String,
            String,
            String,
            String,
            String,
            String,
            String,
            String,
        ) = decode_message(payload, "bootstrap request").await?;

        let received_txn_id: TxnId = received_txn_id.parse().map_err(|error| {
            TCError::bad_request(format!("invalid bootstrap transaction: {error}"))
        })?;
        if received_txn_id != txn_id {
            return Err(TCError::conflict(
                "bootstrap transaction identity changed in transit",
            ));
        }
        let resource: pathlink::Link = resource.parse().map_err(|error| {
            TCError::bad_request(format!("invalid bootstrap resource: {error}"))
        })?;

        if resource.host().is_some() || crate::uri::application_root(&resource).is_none() {
            return Err(TCError::bad_request(
                "bootstrap must name an application Cluster",
            ));
        }

        let peer = Replica::from_wire(endpoint, host, actor_id, algorithm, public_key_b64)?;

        let auth = self.verify_peer(&peer, token).await?;
        Ok((resource, key, peer, auth))
    }

    pub(crate) async fn seal_response(
        &self,
        token: &str,
        state_hash: [u8; 32],
        key: &Key<Aes256GcmSiv>,
    ) -> tc_error::TCResult<(Vec<u8>, Vec<u8>)> {
        let response = (
            token,
            self.authority.host().to_string(),
            self.authority.actor_id().to_string(),
            self.authority.verifying_key().alg().name().to_string(),
            BASE64.encode(self.authority.verifying_key().to_bytes()),
            hex::encode(state_hash),
        );

        let response = encode_message(&response).await?;
        encrypt_with_key(&response, key)
    }

    #[cfg(feature = "http-client")]
    pub(crate) async fn bootstrap_requests<'a>(
        &'a self,
        txn_id: TxnId,
        owner: &crate::auth::SignedToken,
        resource: &pathlink::Link,
        identity: &Replica,
    ) -> TCResult<impl Iterator<Item = TCResult<(Vec<u8>, Vec<u8>)>> + use<'a>> {
        if self.keys.is_empty() {
            return Err(TCError::bad_gateway("bootstrap has no configured PSK"));
        }

        let request = (
            resource.to_string(),
            txn_id.to_string(),
            identity.endpoint().to_owned(),
            identity.host().to_string(),
            identity.actor_id().to_owned(),
            identity.verifying_key().alg().name().to_string(),
            BASE64.encode(identity.verifying_key().to_bytes()),
            owner.jwt(),
        );

        let request = encode_message(&request).await?;
        Ok(self
            .keys
            .iter()
            .map(move |key| encrypt_with_key(&request, key)))
    }

    #[cfg(feature = "http-client")]
    pub(crate) async fn open_response(
        &self,
        endpoint: String,
        nonce: &[u8],
        ciphertext: &[u8],
    ) -> tc_error::TCResult<(Replica, AuthContext, [u8; 32])> {
        let (response, _) = self.decrypt_with_key(nonce, ciphertext)?;
        let (token, host, actor_id, algorithm, public_key_b64, state_hash): (
            String,
            String,
            String,
            String,
            String,
            String,
        ) = decode_message(response, "bootstrap response").await?;

        let state_hash = super::parse_state_hash(&state_hash)
            .ok_or_else(|| TCError::bad_gateway("invalid bootstrap state hash"))?;

        let replica = Replica::from_wire(endpoint, host, actor_id, algorithm, public_key_b64)
            .map_err(TCError::bad_gateway)?;

        let auth = self.verify_peer(&replica, token).await?;
        Ok((replica, auth, state_hash))
    }
}

async fn encode_message<'en, T>(value: &'en T) -> tc_error::TCResult<Vec<u8>>
where
    T: en::ToStream<'en>,
{
    let encode_error = |error| TCError::internal(format!("encode bootstrap message: {error}"));
    let mut stream = destream_json::encode(value).map_err(encode_error)?;
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(encode_error)?;
        if chunk.len() > MAX_BOOTSTRAP_MESSAGE_BYTES - bytes.len() {
            return Err(TCError::bad_request("bootstrap message exceeds its bound"));
        }

        bytes.extend_from_slice(&chunk);
    }

    Ok(bytes)
}

async fn decode_message<T>(bytes: Vec<u8>, label: &str) -> tc_error::TCResult<T>
where
    T: de::FromStream<Context = ()>,
{
    if bytes.len() > MAX_BOOTSTRAP_MESSAGE_BYTES {
        return Err(TCError::bad_request(format!("{label} exceeds its bound")));
    }
    destream_json::try_decode(
        (),
        futures::stream::iter([Ok::<_, std::io::Error>(bytes.into())]),
    )
    .await
    .map_err(|error| TCError::bad_request(format!("invalid {label}: {error}")))
}

#[cfg(all(test, feature = "http-client"))]
#[path = "../../tests/support/replication_issuer.rs"]
mod tests;
