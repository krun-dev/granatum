use super::*;
fn plan() -> CompactionPlan {
    let mut plan = CompactionPlan {
        plan_id: [1; 16],
        identity: WalIdentityV1 {
            tenant_id: "tenant".into(),
            db_id: "db".into(),
            timeline_id: "main".into(),
            storage_shard_id: 1,
            shard_incarnation: 1,
            placement_epoch: 1,
        },
        timeline_epoch: 1,
        expected_base: BaseVersion {
            lsn: 0,
            manifest_digest: [1; 32],
        },
        target: Position {
            lsn: 10,
            digest: [2; 32],
        },
        archived_lsn: 10,
        archive_revision: 1,
        archive_commit_digest: [3; 32],
        logical_page_count: 10,
        inputs: vec![ObjectRef {
            key: "databases/db/base".into(),
            size: 4096,
            digest: [4; 32],
        }],
        tasks: vec![],
    };
    let root = plan.input_root().unwrap();
    plan.tasks = vec![
        CompactionTask {
            output_id: [1; 16],
            pages: PageRange {
                first: 1,
                end_exclusive: 6,
            },
            input_root: root,
        },
        CompactionTask {
            output_id: [2; 16],
            pages: PageRange {
                first: 6,
                end_exclusive: 11,
            },
            input_root: root,
        },
    ];
    plan
}
#[test]
fn installation_requires_complete_exact_outputs_and_current_base() {
    let plan = plan();
    plan.validate().unwrap();
    let request = InstallBaseRequest {
        plan_id: plan.plan_id,
        identity: plan.identity.clone(),
        timeline_epoch: 1,
        expected_base: plan.expected_base,
        target: plan.target,
        logical_page_count: 10,
        manifest: ObjectRef {
            key: "databases/db/manifest".into(),
            size: 1024,
            digest: [5; 32],
        },
        outputs: plan
            .tasks
            .iter()
            .map(|task| TaskOutput {
                output_id: task.output_id,
                pages: task.pages,
                input_root: task.input_root,
                page_index: ObjectRef {
                    key: format!("databases/db/index/{}", hex::encode(task.output_id)),
                    size: 1024,
                    digest: [6; 32],
                },
            })
            .collect(),
    };
    request.validate(&plan, plan.expected_base, 10).unwrap();
    assert!(request
        .validate(
            &plan,
            BaseVersion {
                lsn: plan.target.lsn,
                manifest_digest: [9; 32]
            },
            10
        )
        .is_err());
    assert!(request.validate(&plan, plan.expected_base, 9).is_err());
    let mut partial = request.clone();
    partial.outputs.pop();
    assert!(partial.validate(&plan, plan.expected_base, 10).is_err());
    let mut stale = request;
    stale.outputs[0].output_id = [9; 16];
    assert!(stale.validate(&plan, plan.expected_base, 10).is_err());
    let mut hole = plan.clone();
    hole.tasks[1].pages.first = 7;
    assert!(hole.validate().is_err());
    let mut overlap = plan.clone();
    overlap.tasks[1].pages.first = 5;
    assert!(overlap.validate().is_err());
    let mut reused = plan;
    reused.tasks[1].output_id = reused.tasks[0].output_id;
    assert!(reused.validate().is_err());
}
