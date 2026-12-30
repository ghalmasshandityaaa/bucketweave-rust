use crate::support::*;
use bucketweave::ports::BoxFuture;
use bucketweave::{Client, Code, ListOptions, MaintenanceOptions, PutOptions};
use bucketweave_examples::authorization::{Directory, Member, Policy, Role, STRONG_AUTH_AT};
use std::collections::BTreeMap;

struct Users;

impl Directory for Users {
    fn member<'a>(&'a self, principal: &'a str) -> BoxFuture<'a, Option<Member>> {
        let member = |role, tenant: Option<&str>| Some(Member { role, tenant: tenant.map(Into::into) });
        Box::pin(std::future::ready(match principal {
            "viewer" => member(Role::Viewer, Some("acme")),
            "developer" => member(Role::Developer, Some("acme")),
            "operator" => member(Role::Operator, None),
            "administrator" => member(Role::Administrator, None),
            _ => None,
        }))
    }
}

#[tokio::test]
async fn who_may_do_what() {
    let folder = Folder::new();
    let clock = TestClock::new();
    let client = Client::open(config(&folder).authorizer(Policy::new(Users).with_clock(clock.clock()))).await.unwrap();
    let user = |name: &str| client.for_principal(name, BTreeMap::new());
    let denied = |result: bucketweave::Result<()>| result.unwrap_err().code() == Code::AccessDenied;
    let write = async |name: &str, key: &str| user(name).put(key, "x", PutOptions::default()).await.map(|_| ());
    let list = async |name: &str, prefix: &str| {
        let options = ListOptions { prefix: prefix.into(), ..Default::default() };
        user(name).list(options).await.map(|_| ())
    };
    write("developer", "acme/a").await.unwrap();
    for (name, key) in [
        ("viewer", "acme/a"),
        ("developer", "other/a"),
        ("developer", "acme2/a"),
        ("operator", "acme/a"),
        ("x", "acme/a"),
    ] {
        assert!(denied(write(name, key).await), "{name} {key}");
    }
    list("viewer", "acme/").await.unwrap();
    assert!(denied(list("viewer", "").await) && denied(list("viewer", "acme").await));
    user("operator").run_maintenance(MaintenanceOptions::default()).await.unwrap();
    // A call without a key is not for the members of a tenant.
    assert!(denied(user("developer").run_maintenance(MaintenanceOptions::default()).await.map(|_| ())));

    // Irreversible: only with a strong login that is not old.
    let strong = async |at: Option<i64>| {
        let attributes = at.map(|at| (STRONG_AUTH_AT.to_owned(), at.to_string())).into_iter().collect();
        client.for_principal("administrator", attributes).versions().delete("acme/a", &"0".repeat(32)).await
    };
    for at in [None, Some(clock.now() - 300_001), Some(clock.now() + 1)] {
        assert_eq!(strong(at).await.unwrap_err().code(), Code::AccessDenied, "{at:?}");
    }
    assert_ne!(strong(Some(clock.now() - 300_000)).await.unwrap_err().code(), Code::AccessDenied);
}
