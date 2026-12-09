use serde::{Deserialize, Serialize};
use zero_client::define::{MutatorDefinition, QueryDefinition, define_mutator, define_query};
use zero_client::typed::Direction;
use zero_codegen_tests::test_schema::{Issue, mutate, zql};

pub const OPEN: QueryDefinition<(), (), Issue> = define_query("issues.open", |_, _| {
    zql::issue()
        .where_eq(Issue::CLOSED, false)
        .related(Issue::COMMENTS, |q| q)
        .related(Issue::OWNER, |q| q)
        .order_by(Issue::CREATED_AT, Direction::Asc)
});

#[derive(Serialize, Deserialize)]
pub struct CreateIssue {
    pub id: String,
    pub title: String,
}

pub const CREATE: MutatorDefinition<CreateIssue, ()> =
    define_mutator("issue.create", |tx, args: CreateIssue, _| {
        mutate::issue(tx).insert(&Issue {
            id: args.id,
            title: args.title,
            description: String::new(),
            closed: false,
            created_at: 100.0,
            owner_id: None,
            owner: None,
            comments: None,
            one_comment: None,
            owner_comments: None,
            labels: None,
            aggregates: Default::default(),
        })
    });
