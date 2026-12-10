impl super::Workspace {
    pub(crate) async fn hold_allocation_frontier(
        &self,
    ) -> impl std::ops::Deref<Target = super::ControlFile> + use<> {
        let file = self
            .control
            .read()
            .await
            .get_file(super::LAST_ALLOCATED)
            .unwrap()
            .clone();

        file.read_owned::<super::ControlFile>().await.unwrap()
    }

    pub(crate) async fn has_transaction(&self, txn_id: tc_ir::TxnId) -> tc_error::TCResult<bool> {
        let txns = self.transactions.read().await;
        Ok(txns.get_dir(&txn_id.to_string()).is_some())
    }
}

fn workspace(name: &str) -> super::Workspace {
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("time")
        .as_nanos();

    crate::HostStorage::new(&crate::HostLimits::default().storage)
        .workspace(std::env::temp_dir().join(format!("tc-workspace-{name}-{unique}")))
        .expect("workspace")
}

#[tokio::test]
async fn cleanup_removes_workspaces_through_the_frontier() {
    let workspace = workspace("cleanup-through");
    let older = tc_ir::TxnId::from_parts(tc_ir::NetworkTime::from_nanos(1), 0).with_trace([1; 32]);
    let newer = tc_ir::TxnId::from_parts(tc_ir::NetworkTime::from_nanos(2), 0).with_trace([2; 32]);
    let nested = workspace
        .transaction_child(older, &["nested".into()])
        .await
        .expect("old transaction");

    nested.sync().await.unwrap();

    let survivor = workspace
        .transaction_child(newer, &[])
        .await
        .expect("new transaction");

    assert_eq!(
        workspace
            .transaction_ids()
            .await
            .expect("IDs without records"),
        [older, newer]
    );

    let guard = survivor.write().await;
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        workspace.remove_through(older),
    )
    .await
    .expect("cleanup does not wait for the survivor")
    .expect("cleanup");

    drop(guard);
    assert!(!nested.read().await.path().exists());
    assert_eq!(workspace.transaction_ids().await.expect("IDs"), [newer]);
}
