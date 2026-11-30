//! Read routes for the SQL descriptor catalog.

use std::collections::HashMap;
use std::num::NonZeroUsize;

use anyhow::Context;
use axum::http::{StatusCode, header};
use rstest::rstest;
use serde_json::{Value, json};

use pipette_core::client::ClientStatus;
use pipette_core::config::OfferRule;
use pipette_core::vault::blob_key;
use pipette_httpapi::state::AppState;
use pipette_hub_testkit::{MockFile, MockGate, MockHub, MockRepo};
use pipette_pipeline::vault_check::descriptor_sha256;
use pipette_plan_types::{
    CatalogName, CatalogScope, ClientId, DescriptorEntryKind as Kind,
    DescriptorEntryState as EntryState, DeviceProfile, LogoUri, NonEmptyTrimmedString, NonEmptyVec,
    OrgId, PrincipalOwner, RunMark, Tag, UserPermission, descriptor_digest,
};
use pipette_store::{AuditFilter, DescriptorCatalogStore, RunEvidenceRow};
use pipette_store_testkit::{
    VAULT_BLOB, a_descriptor_entry, a_huggingface_origin, a_member, a_model_member, blob_body,
    vault_blob_sha256, vault_resource_for,
};
use pipette_web_testkit::*;

const BASE: &str = "/api/v1/descriptor-catalog";

macro_rules! sql_state_or_skip {
    ($dir:expr) => {{
        let Some(sql) = seeded_sql_state($dir).await? else {
            return Ok(());
        };
        sql
    }};
}

fn runtime(version: &str, flavor: &str) -> Value {
    json!({
        "type": "llamacpp_cli_stock_tools", "source": "github_release",
        "repository_url": "github.com/ggml-org/llama.cpp",
        "repository_version": version, "flavor": flavor,
    })
}

fn create_body(name: &str, version: &str) -> Value {
    json!({"name": name, "runtimes": [runtime(version, "macos-arm64")]})
}

#[tokio::test]
async fn name_lookup_counts_approved_offers_and_supplies_plan_toml() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut sql = sql_state_or_skip!(dir.path());
    let mut config = (*sql.state.config).clone();
    config.descriptor_catalog.offer_rules.extend([
        OfferRule {
            runtime_type: pipette_plan_types::RuntimeType::LlamacppCliStockTools,
            flavor: Some("macos-arm64".into()),
            requires: ["os:macos".to_owned(), "tag:ready".to_owned()].into(),
            any_of: Vec::new(),
        },
        OfferRule {
            runtime_type: pipette_plan_types::RuntimeType::LlamacppCliStockTools,
            flavor: Some("macos-x64".into()),
            requires: ["os:macos".to_owned()].into(),
            any_of: Vec::new(),
        },
    ]);
    sql.state.config = std::sync::Arc::new(config);
    let state = &sql.state;
    let store = store_of(state)?;
    store
        .create_entry(&a_descriptor_entry(
            "Offer-1",
            Kind::HandMade,
            100,
            a_member("b1", "macos-arm64")?,
        )?)
        .await?;
    store
        .append_members(
            &CatalogScope::Global,
            &CatalogName::try_new("Offer-1")?,
            NonEmptyVec::try_new(vec![
                a_member("b1", "macos-x64")?,
                a_member("b1", "linux-x64-rocm")?,
            ])?,
        )
        .await?;

    for (approved, tagged) in [(true, true), (true, false), (false, true)] {
        let (_, id) = register_pending(state).await?;
        let mut client = state
            .client_store
            .get_client(&id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("registered client missing"))?;
        client.device_profile.device_os_name = Some(NonEmptyTrimmedString::try_new("macOS")?);
        if approved {
            client.status = ClientStatus::Approved;
        }
        state.client_store.put_client(&client).await?;
        if tagged {
            state
                .tag_store
                .add_client_tag(&id, &Tag::try_new("ready")?)
                .await?;
        }
    }
    let without_fleet = registered_user(state, &[]).await?;
    let reader = registered_user(state, &[UserPermission::ReadClients]).await?;
    let uri = format!("{BASE}/names?names=global/Offer-1");
    let (status, ordinary) = read(state, &without_fleet, &uri).await?;
    assert_eq!(status, StatusCode::OK, "{ordinary}");
    assert!(
        ordinary["entries"][0]["members"][0]
            .get("offered_device_count")
            .is_none()
    );

    assert_eq!(
        read(state, &without_fleet, &format!("{uri}&offer_counts=true"))
            .await?
            .0,
        StatusCode::FORBIDDEN
    );
    let (status, counted) = read(state, &reader, &format!("{uri}&offer_counts=true")).await?;
    assert_eq!(status, StatusCode::OK, "{counted}");
    let members = counted["entries"][0]["members"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("members missing"))?;
    assert_eq!(members[0]["offered_device_count"], 1);
    assert_eq!(members[1]["offered_device_count"], 2);
    assert_eq!(members[2]["offered_device_count"], 0);
    let plan_toml = members[0]["plan_toml"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("plan TOML missing"))?;
    let parsed: toml::Value = toml::from_str(&format!("runtime = {plan_toml}"))?;
    assert_eq!(parsed["runtime"]["flavor"].as_str(), Some("macos-arm64"));
    assert_eq!(parsed["runtime"]["repository_version"].as_str(), Some("b1"));
    assert_eq!(
        serde_json::to_value(parsed["runtime"].clone())?,
        members[0]["descriptor"]
    );
    crate::api_schema::assert_conforms("DescriptorEntryLookup", &counted)?;

    let ids = state
        .tag_store
        .list_client_ids_by_tag(&Tag::try_new("ready")?)
        .await?;
    for id in ids {
        state
            .tag_store
            .remove_client_tag(&id, &Tag::try_new("ready")?)
            .await?;
    }
    let (_, without_tag) = read(state, &reader, &format!("{uri}&offer_counts=true")).await?;
    assert_eq!(
        without_tag["entries"][0]["members"][0]["offered_device_count"],
        0
    );
    assert_eq!(
        without_tag["entries"][0]["members"][1]["offered_device_count"],
        2
    );
    Ok(())
}

#[tokio::test]
async fn org_catalog_writes_respect_scope_and_share_cli_checks() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let acme = seed_org(state, "acme").await?.org_id;
    let beta = seed_org(state, "beta").await?.org_id;
    let member = registered_user(state, &[UserPermission::EditCatalog]).await?;
    set_user_org(state, &member.1, Some(acme.clone())).await?;
    let no_grant = registered_user(state, &[]).await?;
    set_user_org(state, &no_grant.1, Some(acme.clone())).await?;
    let server = registered_user(state, &[UserPermission::EditAnyCatalog]).await?;
    store_of(state)?
        .create_entry(&a_descriptor_entry(
            "Fork",
            Kind::Stable,
            100,
            a_member("b0", "macos-arm64")?,
        )?)
        .await?;
    let acme_uri = format!("/api/v1/orgs/{acme}/descriptor-catalog");
    let beta_uri = format!("/api/v1/orgs/{beta}/descriptor-catalog");
    super::api_schema::assert_conforms("CreateDescriptorEntryRequest", &create_body("Fork", "b1"))?;

    assert_eq!(
        signed_json(
            state,
            &no_grant,
            "POST",
            &acme_uri,
            &create_body("Fork", "b1")
        )
        .await?
        .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        signed_json(
            state,
            &member,
            "POST",
            &beta_uri,
            &create_body("Fork", "b1")
        )
        .await?
        .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        signed_json(
            state,
            &member,
            "POST",
            "/api/v1/orgs/acme/descriptor-catalog",
            &create_body("Fork", "b1")
        )
        .await?
        .status(),
        StatusCode::BAD_REQUEST
    );

    let response = signed_json(
        state,
        &member,
        "POST",
        &acme_uri,
        &create_body("Fork", "b1"),
    )
    .await?;
    assert_eq!(response.status(), StatusCode::CREATED);
    let created = body_json(response).await?;
    super::api_schema::assert_conforms("DescriptorEntryListRow", &created)?;
    assert_eq!(created["name"], "Fork");
    assert_eq!(created["scope"], acme.as_str());
    assert_eq!(created["display_name"], "Fork");
    assert_eq!(created["created_by"], format!("account:{}", member.1));
    assert_eq!(created["members"].as_array().map(Vec::len), Some(1));
    assert_eq!(
        signed_json(
            state,
            &member,
            "POST",
            &acme_uri,
            &create_body("fOrK", "b1")
        )
        .await?
        .status(),
        StatusCode::CONFLICT
    );

    // The same name in another scope is independent; an org may also use
    // a global importer pattern.
    let response = signed_json(
        state,
        &server,
        "POST",
        &beta_uri,
        &create_body("Fork", "b2"),
    )
    .await?;
    assert_eq!(response.status(), StatusCode::CREATED);
    assert_eq!(body_json(response).await?["display_name"], "beta/Fork");
    let beta_audit = state
        .audit_store
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("audit store"))?;
    let beta_events = beta_audit
        .list_events(
            &AuditFilter {
                org_id: Some(beta.clone()),
                ..Default::default()
            },
            None,
            NonZeroUsize::new(100).unwrap_or(NonZeroUsize::MIN),
        )
        .await?;
    assert!(
        beta_events.items.iter().any(|event| matches!(
            &event.action,
            pipette_plan_types::AuditAction::Http { route, status: 201, .. }
                if route == "/api/v1/orgs/{org_id}/descriptor-catalog"
        )),
        "an outside editor's write reaches the target organization's audit log"
    );
    let response = signed_json(
        state,
        &member,
        "POST",
        &acme_uri,
        &create_body("llamacpp-v0.7.0", "b3"),
    )
    .await?;
    assert_eq!(response.status(), StatusCode::CREATED);

    let member_uri = format!("{acme_uri}/fOrK/members");
    super::api_schema::assert_conforms(
        "AddDescriptorMemberRequest",
        &json!({"runtime": runtime("b1", "macos-x64")}),
    )?;
    let appended = signed_json(
        state,
        &member,
        "POST",
        &member_uri,
        &json!({"runtime": runtime("b1", "macos-x64")}),
    )
    .await?;
    assert_eq!(appended.status(), StatusCode::OK);
    let appended = body_json(appended).await?;
    assert_eq!(appended["name"], "Fork");
    assert_eq!(appended["display_name"], "Fork");
    assert_eq!(appended["members"].as_array().map(Vec::len), Some(2));
    assert_eq!(
        signed_json(
            state,
            &member,
            "POST",
            &member_uri,
            &json!({"runtime": runtime("b2", "linux-x64")})
        )
        .await?
        .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        signed_json(
            state,
            &member,
            "POST",
            &member_uri,
            &json!({"runtime": runtime("b1", "macos-x64")})
        )
        .await?
        .status(),
        StatusCode::CONFLICT
    );
    let vault = json!({
        "type": "llamacpp_cli_stock_tools", "source": "vault_remote_archive",
        "url": "/vault/resources/vault_1/content", "principal_id": acme.as_str(),
        "flavor": "macos-arm64",
    });
    assert_eq!(
        signed_json(
            state,
            &member,
            "POST",
            &acme_uri,
            &json!({"name":"Vault", "runtimes":[vault.clone()]})
        )
        .await?
        .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        signed_json(
            state,
            &member,
            "POST",
            &member_uri,
            &json!({"runtime":vault})
        )
        .await?
        .status(),
        StatusCode::BAD_REQUEST
    );
    let mut model = a_descriptor_entry(
        "Model-1",
        Kind::HandMade,
        100,
        a_model_member("gguf_text", "AcmeLM-3B-GGUF", "q4_0")?,
    )?;
    model.scope = CatalogScope::Org(acme.clone());
    store_of(state)?.create_entry(&model).await?;
    let model_state_uri = format!("{acme_uri}/Model-1/state");
    assert_eq!(
        signed_json(
            state,
            &member,
            "POST",
            &model_state_uri,
            &json!({"action":"pin"})
        )
        .await?
        .status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        store_of(state)?
            .get_entry(&CatalogScope::Org(acme.clone()), &model.name)
            .await?
            .map(|entry| entry.state),
        Some(EntryState::Pinned)
    );
    assert_eq!(
        signed_json(
            state,
            &member,
            "POST",
            &model_state_uri,
            &json!({"action":"tombstone", "confirmation":"Model-1"})
        )
        .await?
        .status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        store_of(state)?
            .get_entry(&CatalogScope::Org(acme.clone()), &model.name)
            .await?
            .map(|entry| entry.state),
        Some(EntryState::Tombstoned)
    );
    Ok(())
}

#[tokio::test]
async fn org_catalog_state_and_audit() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let acme = seed_org(state, "acme").await?.org_id;
    let member = registered_user(state, &[UserPermission::EditCatalog]).await?;
    set_user_org(state, &member.1, Some(acme.clone())).await?;
    let base = format!("/api/v1/orgs/{acme}/descriptor-catalog");
    assert_eq!(
        signed_json(state, &member, "POST", &base, &create_body("Fork", "b1"))
            .await?
            .status(),
        StatusCode::CREATED
    );
    let members = format!("{base}/Fork/members");
    assert_eq!(
        signed_json(
            state,
            &member,
            "POST",
            &members,
            &json!({"runtime": runtime("b1", "macos-x64")})
        )
        .await?
        .status(),
        StatusCode::OK
    );
    let state_uri = format!("{base}/Fork/state");
    super::api_schema::assert_conforms(
        "ChangeDescriptorEntryStateRequest",
        &json!({"action":"pin"}),
    )?;
    for action in ["pin", "unpin", "hide", "unhide"] {
        assert_eq!(
            signed_json(
                state,
                &member,
                "POST",
                &state_uri,
                &json!({"action": action})
            )
            .await?
            .status(),
            StatusCode::NO_CONTENT,
            "{action}"
        );
    }
    assert_eq!(
        signed_json(
            state,
            &member,
            "POST",
            &state_uri,
            &json!({"action":"unhide"})
        )
        .await?
        .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        signed_json(
            state,
            &member,
            "POST",
            &state_uri,
            &json!({"action":"tombstone"})
        )
        .await?
        .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        signed_json(
            state,
            &member,
            "POST",
            &state_uri,
            &json!({"action":"tombstone", "confirmation":"fork"})
        )
        .await?
        .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        signed_json(
            state,
            &member,
            "POST",
            &state_uri,
            &json!({"action":"tombstone", "confirmation":"Fork"})
        )
        .await?
        .status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        signed_json(state, &member, "POST", &base, &create_body("Fork", "b1"))
            .await?
            .status(),
        StatusCode::CONFLICT
    );

    let audit = state
        .audit_store
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("audit store"))?;
    let page = audit
        .list_events(
            &AuditFilter {
                org_id: Some(acme.clone()),
                ..Default::default()
            },
            None,
            NonZeroUsize::new(100).unwrap_or(NonZeroUsize::MIN),
        )
        .await?;
    let writes = page
        .items
        .iter()
        .filter(|event| {
            matches!(&event.action, pipette_plan_types::AuditAction::Http { route, status, .. }
            if route.contains("/descriptor-catalog") && matches!(status, 200 | 201 | 204))
        })
        .count();
    assert_eq!(
        writes, 7,
        "each successful write is in the organization's audit log"
    );
    Ok(())
}

/// A name with a space travels percent-encoded in a signed path and
/// form-encoded in a signed query, as the console sends it.
#[tokio::test]
async fn a_spaced_name_round_trips_through_signed_paths_and_queries() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let acme = seed_org(state, "acme").await?.org_id;
    let member = registered_user(state, &[UserPermission::EditCatalog]).await?;
    set_user_org(state, &member.1, Some(acme.clone())).await?;
    let base = format!("/api/v1/orgs/{acme}/descriptor-catalog");
    let created = signed_json(state, &member, "POST", &base, &create_body("My Fork", "b1")).await?;
    assert_eq!(created.status(), StatusCode::CREATED);
    let added = signed_json(
        state,
        &member,
        "POST",
        &format!("{base}/my%20fork/members"),
        &json!({"runtime": runtime("b1", "macos-x64")}),
    )
    .await?;
    assert_eq!(added.status(), StatusCode::OK);

    let (status, named) = read(
        state,
        &member,
        &format!("{BASE}/names?names=acme/My+Fork,my%20fork"),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{named}");
    assert_eq!(named["entries"][0]["name"], "My Fork", "{named}");
    assert_eq!(
        named["entries"][0]["members"].as_array().map(Vec::len),
        Some(2),
        "{named}"
    );
    assert_eq!(named["unknown"], json!([]), "{named}");
    Ok(())
}

#[tokio::test]
async fn short_list_selects_and_reports_every_withheld_member() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut sql = sql_state_or_skip!(dir.path());
    let mut config = (*sql.state.config).clone();
    config.descriptor_catalog.offer_rules.extend([
        OfferRule {
            runtime_type: pipette_plan_types::RuntimeType::LlamacppCliStockTools,
            flavor: Some("macos-arm64".into()),
            requires: [
                "os:macos".to_owned(),
                "chip:applem4".to_owned(),
                "runtime:llama_cpp".to_owned(),
                "tag:ready".to_owned(),
            ]
            .into(),
            any_of: Vec::new(),
        },
        OfferRule {
            runtime_type: pipette_plan_types::RuntimeType::LlamacppCliStockTools,
            flavor: Some("macos-x64".into()),
            requires: ["os:macos".to_owned()].into(),
            any_of: Vec::new(),
        },
    ]);
    sql.state.config = std::sync::Arc::new(config);
    let state = &sql.state;
    let store = store_of(state)?;
    for (name, second, flavor, status) in [
        ("Pinned-1", 500, "macos-arm64", EntryState::Pinned),
        ("Mixed-1", 400, "macos-arm64", EntryState::Active),
        ("No-Offer-1", 300, "linux-x64-rocm", EntryState::Active),
        ("Hidden-1", 200, "linux-x64-rocm", EntryState::Hidden),
        ("Gone-1", 100, "linux-x64-rocm", EntryState::Tombstoned),
    ] {
        store
            .create_entry(&a_descriptor_entry(
                name,
                Kind::Stable,
                second,
                a_member("b1", flavor)?,
            )?)
            .await?;
        if status != EntryState::Active {
            store
                .set_state(
                    &pipette_plan_types::CatalogScope::Global,
                    &CatalogName::try_new(name)?,
                    status,
                )
                .await?;
        }
    }
    let mut org_only = a_descriptor_entry(
        "Org-Only-1",
        Kind::HandMade,
        600,
        a_member("b1", "macos-arm64")?,
    )?;
    org_only.scope = CatalogScope::Org(pipette_plan_types::OrgId::try_new("org_acme")?);
    store.create_entry(&org_only).await?;
    store
        .append_members(
            &pipette_plan_types::CatalogScope::Global,
            &CatalogName::try_new("Mixed-1")?,
            NonEmptyVec::try_new(vec![
                a_member("b1", "linux-x64-rocm")?,
                a_member("b1", "macos-x64")?,
            ])?,
        )
        .await?;
    let (_, client_id) = register_pending(state).await?;
    let mut client = state
        .client_store
        .get_client(&client_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("registered client missing"))?;
    client.device_profile = DeviceProfile {
        device_os_name: Some(NonEmptyTrimmedString::try_new("macOS")?),
        device_chip_model: Some(NonEmptyTrimmedString::try_new("Apple M4")?),
        ..Default::default()
    };
    client.capabilities.insert("runtime:llama_cpp".into());
    state.client_store.put_client(&client).await?;
    let ready = Tag::try_new("ready")?;
    state.tag_store.add_client_tag(&client_id, &ready).await?;
    let signer = registered_user(state, &[UserPermission::ReadClients]).await?;
    let uri = format!("{BASE}/devices/{client_id}");
    let (status, body) = read(state, &signer, &uri).await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["next_cursor"], Value::Null);
    assert_eq!(body["unreadable"], 0);
    assert_eq!(body["items"].as_array().map(Vec::len), Some(2));
    assert_eq!(body["items"][0]["name"], "Pinned-1");
    assert_eq!(body["items"][1]["name"], "Mixed-1");
    assert_eq!(body["items"][1]["descriptor_kind"], "runtime");
    assert_eq!(
        body["items"][1]["members"].as_array().map(Vec::len),
        Some(1)
    );
    assert_eq!(
        body["items"][1]["members"][0]["member_key"],
        json!({"kind":"runtime","flavor":"macos-arm64"})
    );
    assert_eq!(
        body["items"][1]["members"][0]["descriptor"]["flavor"],
        "macos-arm64"
    );
    assert_eq!(body["withheld"]["member_count"], 2);
    assert_eq!(body["withheld"]["entry_count"], 1);
    assert_eq!(body["withheld"]["members"][0]["name"], "Mixed-1");
    assert_eq!(body["withheld"]["members"][0]["reason_code"], "no_rule");
    assert!(
        body["withheld"]["members"][0]["reason"]
            .as_str()
            .unwrap_or_default()
            .contains("linux-x64-rocm")
    );
    assert_eq!(body["withheld"]["members"][1]["name"], "No-Offer-1");
    crate::api_schema::assert_conforms("DescriptorCatalogShortList", &body)?;

    state
        .tag_store
        .remove_client_tag(&client_id, &ready)
        .await?;
    let (status, without_tag) = read(state, &signer, &uri).await?;
    assert_eq!(status, StatusCode::OK, "{without_tag}");
    assert_eq!(without_tag["items"].as_array().map(Vec::len), Some(1));
    assert_eq!(without_tag["items"][0]["name"], "Mixed-1");
    assert_eq!(
        without_tag["items"][0]["members"][0]["member_key"]["flavor"],
        "macos-x64"
    );
    assert_eq!(without_tag["withheld"]["member_count"], 4);
    assert_eq!(without_tag["withheld"]["entry_count"], 2);
    assert_eq!(
        without_tag["withheld"]["members"][0]["reason_code"],
        "not_met"
    );
    Ok(())
}

/// A member of the iOS app's llama.cpp at build `version`.
fn an_app_member(version: &str) -> anyhow::Result<pipette_plan_types::DescriptorMember> {
    Ok(pipette_plan_types::DescriptorMember::new(
        serde_json::from_value(json!({
            "type": "llamacpp_ios_pipette", "repository_url": "github.com/ggml-org/llama.cpp",
            "repository_version": version, "flavor": "ios-arm64",
        }))?,
        jiff::Timestamp::now(),
    )?)
}

fn add_ios_app_offer_rule(state: &mut AppState) {
    let config = std::sync::Arc::make_mut(&mut state.config);
    config.descriptor_catalog.offer_rules.push(OfferRule {
        runtime_type: pipette_plan_types::RuntimeType::LlamacppIosPipette,
        flavor: Some("ios-arm64".into()),
        requires: ["os:ios".to_owned()].into(),
        any_of: Vec::new(),
    });
}

async fn register_ios_app_device(
    state: &AppState,
    status: ClientStatus,
    build_flag: String,
) -> anyhow::Result<(ed25519_dalek::SigningKey, ClientId)> {
    let (key, client_id) = register_pending(state).await?;
    let mut client = state
        .client_store
        .get_client(&client_id)
        .await?
        .context("registered client missing")?;
    client.status = status;
    client.device_profile.device_os_name = Some(NonEmptyTrimmedString::try_new("iOS")?);
    client.capabilities.insert(build_flag);
    state.client_store.put_client(&client).await?;
    Ok((key, client_id))
}

/// A flavorless rule offers Apple Foundation to an iOS device, and that offer
/// carries the system model that ships with the OS.
#[tokio::test]
async fn short_list_offers_apple_foundation_and_its_system_model() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut sql = sql_state_or_skip!(dir.path());
    std::sync::Arc::make_mut(&mut sql.state.config)
        .descriptor_catalog
        .offer_rules
        .push(OfferRule {
            runtime_type: pipette_plan_types::RuntimeType::AppleFoundation,
            flavor: None,
            requires: ["os:ios".to_owned()].into(),
            any_of: Vec::new(),
        });
    let state = &sql.state;
    let store = store_of(state)?;
    let now = jiff::Timestamp::now();
    store
        .create_entry(&a_descriptor_entry(
            "apple-foundation",
            Kind::HandMade,
            200,
            pipette_plan_types::DescriptorMember::new(
                serde_json::from_value(json!({"type": "apple_foundation"}))?,
                now,
            )?,
        )?)
        .await?;
    store
        .create_entry(&a_descriptor_entry(
            "apple-foundation-text",
            Kind::HandMade,
            100,
            pipette_plan_types::DescriptorMember::new_model(
                pipette_plan_types::Model::AppleFoundationText,
                pipette_plan_types::QuantizationLabel::try_new("default")?,
                now,
            )?,
        )?)
        .await?;
    let (_, client_id) = register_ios_app_device(
        state,
        ClientStatus::Approved,
        "runtime:apple_foundation".to_owned(),
    )
    .await?;
    let signer = registered_user(state, &[UserPermission::ReadClients]).await?;

    let (status, body) = read(state, &signer, &format!("{BASE}/devices/{client_id}")).await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        field_of(&body["items"], "name"),
        Some(vec![
            json!("apple-foundation"),
            json!("apple-foundation-text")
        ]),
        "{body}"
    );
    assert_eq!(
        body["items"][1]["members"][0]["selector"],
        "apple-foundation-text::system::default"
    );
    assert_eq!(body["withheld"]["member_count"], 0, "{body}");
    crate::api_schema::assert_conforms("DescriptorCatalogShortList", &body)?;
    Ok(())
}

/// Each iOS app build is its own entry. A device that reports one build flag
/// resolves that entry; the other entry withholds its member as `no_build`.
#[tokio::test]
async fn short_list_resolves_the_app_build_that_a_device_reports() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut sql = sql_state_or_skip!(dir.path());
    add_ios_app_offer_rule(&mut sql.state);
    let state = &sql.state;
    let store = store_of(state)?;
    let (reported, other) = (an_app_member("b2")?, an_app_member("b1")?);
    let reported_flag = reported
        .app_build_flag()
        .context("an iOS app runtime has a build flag")?;
    let other_flag = other
        .app_build_flag()
        .context("an iOS app runtime has a build flag")?;
    store
        .create_entry(&a_descriptor_entry(
            "App-B2",
            Kind::HandMade,
            200,
            reported,
        )?)
        .await?;
    store
        .create_entry(&a_descriptor_entry("App-B1", Kind::HandMade, 100, other)?)
        .await?;
    let (_, client_id) =
        register_ios_app_device(state, ClientStatus::Approved, reported_flag).await?;
    let signer = registered_user(state, &[UserPermission::ReadClients]).await?;

    let (status, body) = read(state, &signer, &format!("{BASE}/devices/{client_id}")).await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        field_of(&body["items"], "name"),
        Some(vec![json!("App-B2")])
    );
    assert_eq!(
        body["items"][0]["members"][0]["descriptor"]["repository_version"],
        "b2"
    );
    assert_eq!(body["withheld"]["member_count"], 1);
    assert_eq!(body["withheld"]["entry_count"], 1);
    assert_eq!(body["withheld"]["members"][0]["name"], "App-B1");
    assert_eq!(body["withheld"]["members"][0]["reason_code"], "no_build");
    assert!(
        body["withheld"]["members"][0]["reason"]
            .as_str()
            .unwrap_or_default()
            .contains(&other_flag)
    );
    crate::api_schema::assert_conforms("DescriptorCatalogShortList", &body)?;

    for (name, offered) in [("App-B2", 1), ("App-B1", 0)] {
        let uri = format!("{BASE}/names?names=global/{name}&offer_counts=true");
        let (status, counted) = read(state, &signer, &uri).await?;
        assert_eq!(status, StatusCode::OK, "{counted}");
        assert_eq!(
            counted["entries"][0]["members"][0]["offered_device_count"], offered,
            "{name}"
        );
    }
    Ok(())
}

/// A device reads its own short list at `/clients/me/descriptor-catalog`. The
/// global app build `App-B2` gives the device the `gguf_text` members that its
/// runtime loads. Only an approved acme device can read `AcmeLM` and fetch the
/// logo of its family.
#[rstest]
#[case::approved_acme_device(
    "acme",
    ClientStatus::Approved,
    &["App-B2", "AcmeLM"],
    &["AcmeLM::mlx::4bit"],
)]
#[case::approved_beta_device("beta", ClientStatus::Approved, &["App-B2"], &[])]
#[case::pending_acme_device("acme", ClientStatus::Pending, &["App-B2"], &[])]
#[tokio::test]
async fn a_device_reads_its_own_short_list(
    #[case] owner: &str,
    #[case] status: ClientStatus,
    #[case] expected_items: &[&str],
    #[case] expected_withheld: &[&str],
) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut sql = sql_state_or_skip!(dir.path());
    add_ios_app_offer_rule(&mut sql.state);
    let state = &sql.state;
    let store = store_of(state)?;
    let acme = seed_org(state, "acme").await?.org_id;
    let beta = seed_org(state, "beta").await?.org_id;
    let app = an_app_member("b2")?;
    let app_flag = app
        .app_build_flag()
        .context("an iOS app runtime has a build flag")?;
    store
        .create_entry(&a_descriptor_entry("App-B2", Kind::HandMade, 200, app)?)
        .await?;
    let mut acme_model = a_model_entry_of(
        "AcmeLM",
        150,
        &[
            ("gguf_text", "AcmeLM-GGUF", "q4_0"),
            ("mlx", "AcmeLM-MLX-4bit", "4bit"),
        ],
    )?;
    acme_model.scope = CatalogScope::Org(acme.clone());
    store.create_entry(&acme_model).await?;
    let acme_logo = LogoUri::try_new("data:image/png;base64,QUNNRQ==")?;
    store
        .set_family_logo(
            &acme_model.scope,
            &CatalogName::try_new("AcmeLM")?,
            Some(&acme_logo),
            None,
        )
        .await?;
    let (key, client_id) = register_ios_app_device(state, status, app_flag).await?;
    let org = if owner == "acme" { &acme } else { &beta };
    own_client_by_org(state, &client_id, org).await?;

    let response = authed_get(state, &key, &client_id, "/clients/me/descriptor-catalog").await?;
    let status = response.status();
    let cache_control = response.headers().get(header::CACHE_CONTROL).cloned();
    let body = body_json(response).await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        cache_control.as_ref().and_then(|value| value.to_str().ok()),
        Some("private, no-store")
    );
    let expected: Vec<Value> = expected_items.iter().map(|name| json!(name)).collect();
    assert_eq!(field_of(&body["items"], "name"), Some(expected), "{body}");
    let withheld = &body["withheld"];
    assert_eq!(withheld["entry_count"], 0, "{body}");
    assert_eq!(withheld["member_count"], expected_withheld.len(), "{body}");
    assert_eq!(
        field_of(&withheld["members"], "selector"),
        Some(
            expected_withheld
                .iter()
                .map(|selector| json!(selector))
                .collect()
        ),
        "{body}"
    );
    let acme_model = body["items"]
        .as_array()
        .and_then(|items| items.iter().find(|item| item["name"] == "AcmeLM"));
    let logo_path = format!(
        "/clients/me/descriptor-catalog/family-logos/{}",
        acme_logo.sha256()
    );
    let logo = authed_get(state, &key, &client_id, &logo_path).await?;
    let logo_status = logo.status();
    let logo_cache = logo.headers().get(header::CACHE_CONTROL).cloned();
    let logo_body = body_json(logo).await?;
    assert_eq!(
        logo_cache.as_ref().and_then(|value| value.to_str().ok()),
        Some("private, no-store")
    );
    if acme_model.is_some() {
        assert_eq!(logo_status, StatusCode::OK, "{logo_body}");
        crate::api_schema::assert_conforms("DescriptorFamilyLogo", &logo_body)?;
        assert_eq!(
            logo_body,
            json!({"sha256": acme_logo.sha256(), "logo_uri": acme_logo.as_str()})
        );
    } else {
        assert_eq!(logo_status, StatusCode::NOT_FOUND, "{logo_body}");
    }
    if let Some(model) = acme_model {
        assert_eq!(model["family"], "AcmeLM", "{body}");
        assert_eq!(model["family_logo_sha256"], acme_logo.sha256(), "{body}");
        assert_eq!(
            field_of(&model["members"], "selector"),
            Some(vec![json!("AcmeLM::gguf::q4_0")]),
            "{body}"
        );
    }
    crate::api_schema::assert_conforms("DescriptorCatalogShortList", &body)?;
    Ok(())
}

/// Desktop availability gates both regular and speculative MLX model entries.
#[rstest]
#[case::available("macOS", Some("arm64"), &["runtime:mlx"], true)]
#[case::not_installed("macOS", Some("arm64"), &[], false)]
#[case::ios("iOS", Some("arm64"), &["runtime:mlx"], false)]
#[tokio::test]
async fn short_list_requires_desktop_mlx_availability(
    #[case] os: &str,
    #[case] arch: Option<&str>,
    #[case] flags: &[&str],
    #[case] offered: bool,
) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut sql = sql_state_or_skip!(dir.path());
    let mut config = (*sql.state.config).clone();
    config.descriptor_catalog.offer_rules.push(OfferRule {
        runtime_type: pipette_plan_types::RuntimeType::MlxMacosPipette,
        flavor: Some("macos-arm64".into()),
        requires: ["os:macos", "runtime:mlx"]
            .into_iter()
            .map(str::to_owned)
            .collect(),
        any_of: Vec::new(),
    });
    sql.state.config = std::sync::Arc::new(config);
    let state = &sql.state;
    let store = store_of(state)?;
    let runtime = pipette_plan_types::DescriptorMember::new(
        serde_json::from_value(json!({
            "type": "mlx_macos_pipette", "version": "0.31.3", "flavor": "macos-arm64",
            "source": { "type": "pip_requirements_text", "contents": "mlx-lm==0.31.3" },
        }))?,
        jiff::Timestamp::now(),
    )?;
    store
        .create_entry(&a_descriptor_entry(
            "MLX-Runtime",
            Kind::HandMade,
            300,
            runtime,
        )?)
        .await?;
    for (name, second, model_type) in [
        ("MLX-Model", 200, "mlx"),
        ("MLX-Speculative", 100, "mlx_speculative"),
    ] {
        store
            .create_entry(&a_model_entry_of(
                name,
                second,
                &[(model_type, "AcmeLM-3B-MLX", "4bit")],
            )?)
            .await?;
    }
    let (_, client_id) = register_pending(state).await?;
    let mut client = state
        .client_store
        .get_client(&client_id)
        .await?
        .context("registered client")?;
    client.status = ClientStatus::Approved;
    client.device_profile.device_os_name = Some(NonEmptyTrimmedString::try_new(os)?);
    client.device_profile.device_cpu_arch = arch.map(NonEmptyTrimmedString::try_new).transpose()?;
    client.capabilities = flags.iter().map(|flag| (*flag).to_owned()).collect();
    state.client_store.put_client(&client).await?;
    let signer = registered_user(state, &[UserPermission::ReadClients]).await?;
    let (status, body) = read(state, &signer, &format!("{BASE}/devices/{client_id}")).await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    if offered {
        assert_eq!(
            field_of(&body["items"], "name"),
            Some(vec![
                json!("MLX-Runtime"),
                json!("MLX-Model"),
                json!("MLX-Speculative"),
            ]),
            "{body}"
        );
        for (item, expected_type) in body["items"].as_array().context("items")?.iter().zip([
            "mlx_macos_pipette",
            "mlx",
            "mlx_speculative",
        ]) {
            assert_eq!(item["members"].as_array().context("members")?.len(), 1);
            assert_eq!(item["members"][0]["descriptor"]["type"], expected_type);
        }
        assert_eq!(body["withheld"]["member_count"], 0);
    } else {
        assert_eq!(body["items"], json!([]));
        assert_eq!(body["withheld"]["member_count"], 3);
        assert_eq!(body["withheld"]["entry_count"], 3);
        let withheld = body["withheld"]["members"]
            .as_array()
            .context("withheld members")?;
        for (name, reason) in [
            ("MLX-Runtime", "not_met"),
            ("MLX-Model", "no_runtime"),
            ("MLX-Speculative", "no_runtime"),
        ] {
            let member = withheld
                .iter()
                .find(|member| member["name"] == name)
                .context("withheld member")?;
            assert_eq!(member["reason_code"], reason, "{body}");
        }
    }
    crate::api_schema::assert_conforms("DescriptorCatalogShortList", &body)?;
    Ok(())
}

#[tokio::test]
async fn short_list_uses_fleet_read_gate_and_unknown_device_is_404() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let (_, client_id) = register_pending(state).await?;
    let uri = format!("{BASE}/devices/{client_id}");
    let without_fleet = registered_user(state, &[]).await?;
    assert_eq!(
        read(state, &without_fleet, &uri).await?.0,
        StatusCode::FORBIDDEN
    );
    let with_fleet = registered_user(state, &[UserPermission::ReadClients]).await?;
    let unknown = format!("{BASE}/devices/ev1_unknown");
    assert_eq!(
        read(state, &with_fleet, &unknown).await?.0,
        StatusCode::NOT_FOUND
    );
    Ok(())
}

#[tokio::test]
async fn short_list_drains_every_store_page() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut sql = sql_state_or_skip!(dir.path());
    let mut config = (*sql.state.config).clone();
    config.descriptor_catalog.offer_rules.push(OfferRule {
        runtime_type: pipette_plan_types::RuntimeType::LlamacppCliStockTools,
        flavor: Some("macos-arm64".into()),
        requires: ["os:macos".to_owned()].into(),
        any_of: Vec::new(),
    });
    sql.state.config = std::sync::Arc::new(config);
    let state = &sql.state;
    let store = store_of(state)?;
    for index in 0..201 {
        store
            .create_entry(&a_descriptor_entry(
                &format!("Entry-{index:03}"),
                Kind::HandMade,
                index + 1000,
                a_member("b1", "macos-arm64")?,
            )?)
            .await?;
    }
    let (_, client_id) = register_pending(state).await?;
    let mut client = state
        .client_store
        .get_client(&client_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("registered client missing"))?;
    client.device_profile.device_os_name = Some(NonEmptyTrimmedString::try_new("macOS")?);
    state.client_store.put_client(&client).await?;
    let signer = registered_user(state, &[UserPermission::ReadClients]).await?;
    let (status, body) = read(state, &signer, &format!("{BASE}/devices/{client_id}")).await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["items"].as_array().map(Vec::len), Some(201));
    assert_eq!(body["items"][0]["name"], "Entry-200");
    assert_eq!(body["items"][200]["name"], "Entry-000");
    assert_eq!(body["next_cursor"], Value::Null);
    assert_eq!(body["unreadable"], 0);
    assert_eq!(body["withheld"]["member_count"], 0);
    Ok(())
}

/// A Windows device, and a reader who may read it. The offer rules offer the
/// device llama.cpp `windows-x64-cpu` and `ovms` `windows-x64`. Returns the
/// short list's URI and the reader's signer.
async fn windows_device(
    sql: &mut SqlState,
) -> anyhow::Result<(
    String,
    (
        ed25519_dalek::SigningKey,
        pipette_plan_types::UserId,
        pipette_plan_types::UserKeyId,
    ),
)> {
    let mut config = (*sql.state.config).clone();
    config.descriptor_catalog.offer_rules.extend([
        OfferRule {
            runtime_type: pipette_plan_types::RuntimeType::LlamacppCliStockTools,
            flavor: Some("windows-x64-cpu".into()),
            requires: ["os:windows".to_owned()].into(),
            any_of: Vec::new(),
        },
        OfferRule {
            runtime_type: pipette_plan_types::RuntimeType::Ovms,
            flavor: Some("windows-x64".into()),
            requires: ["os:windows".to_owned()].into(),
            any_of: Vec::new(),
        },
    ]);
    sql.state.config = std::sync::Arc::new(config);
    let state = &sql.state;
    let (_, client_id) = register_pending(state).await?;
    let mut client = state
        .client_store
        .get_client(&client_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("registered client missing"))?;
    client.device_profile.device_os_name = Some(NonEmptyTrimmedString::try_new("Windows")?);
    state.client_store.put_client(&client).await?;
    let signer = registered_user(state, &[UserPermission::ReadClients]).await?;
    Ok((format!("{BASE}/devices/{client_id}"), signer))
}

/// A runtime member of `runtime_type`, `llamacpp_cli_stock_tools` or `ovms`,
/// with `flavor`.
fn a_runtime_member(
    runtime_type: &str,
    flavor: &str,
) -> anyhow::Result<pipette_plan_types::DescriptorMember> {
    if runtime_type != "ovms" {
        return a_member("b1", flavor);
    }
    Ok(pipette_plan_types::DescriptorMember::new(
        serde_json::from_value(json!({
            "type": "ovms", "source": "github_release",
            "repository_url": "github.com/openvinotoolkit/model_server",
            "repository_version": "v2026.4.0", "flavor": flavor,
        }))?,
        jiff::Timestamp::now(),
    )?)
}

/// The `key` field of each object in the array `array`.
fn field_of(array: &Value, key: &str) -> Option<Vec<Value>> {
    array
        .as_array()
        .map(|items| items.iter().map(|item| item[key].clone()).collect())
}

/// A model entry with one member for each of `members`: a model type, its
/// repository and its quantization.
fn a_model_entry_of(
    name: &str,
    release_second: i64,
    members: &[(&str, &str, &str)],
) -> anyhow::Result<pipette_plan_types::DescriptorEntry> {
    let members = members
        .iter()
        .map(|(model_type, repo, quantization)| a_model_member(model_type, repo, quantization))
        .collect::<anyhow::Result<Vec<_>>>()?;
    let mut entry = a_descriptor_entry(
        name,
        Kind::HandMade,
        release_second,
        members.first().cloned().context("a member")?,
    )?;
    entry.members = NonEmptyVec::try_new(members)?;
    Ok(entry)
}

/// The model entry `AcmeLM-3B` has release second 150: between the two
/// runtime entries, so only grouping by kind puts it last.
#[rstest]
#[case::loadable_members_offered(
    &[
        ("llamacpp-v0.7.0", 200, "llamacpp_cli_stock_tools", "windows-x64-cpu"),
        ("ovms-v2026.4.0", 100, "ovms", "windows-x64"),
    ],
    &[
        ("gguf_text", "AcmeLM-3B-GGUF", "q4_0"),
        ("openvino", "AcmeLM-3B-int4-ov", "int4"),
        ("onnx_genai", "AcmeLM-3B-onnx", "int4"),
        ("mlx", "AcmeLM-3B-MLX-4bit", "4bit"),
    ],
    &["llamacpp-v0.7.0", "ovms-v2026.4.0", "AcmeLM-3B"],
    &["AcmeLM-3B::gguf::q4_0", "AcmeLM-3B::openvino::int4"],
    0,
    &[
        ("AcmeLM-3B::onnx::int4", "no offered runtime loads `onnx_genai`"),
        ("AcmeLM-3B::mlx::4bit", "no offered runtime loads `mlx`"),
    ],
)]
#[case::no_runtime_offered(
    &[],
    &[
        ("gguf_text", "AcmeLM-3B-GGUF", "q4_0"),
        ("onnx_genai", "AcmeLM-3B-onnx", "int4"),
    ],
    &[],
    &[],
    1,
    &[
        ("AcmeLM-3B::gguf::q4_0", "no offered runtime loads `gguf_text`"),
        ("AcmeLM-3B::onnx::int4", "no offered runtime loads `onnx_genai`"),
    ],
)]
#[tokio::test]
async fn short_list_offers_model_members_that_an_offered_runtime_loads(
    #[case] runtime_entries: &[(&str, i64, &str, &str)],
    #[case] model_members: &[(&str, &str, &str)],
    #[case] expected_items: &[&str],
    #[case] expected_offered: &[&str],
    #[case] expected_withheld_entries: usize,
    #[case] expected_withheld: &[(&str, &str)],
) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut sql = sql_state_or_skip!(dir.path());
    let (uri, signer) = windows_device(&mut sql).await?;
    let state = &sql.state;
    let store = store_of(state)?;
    for (name, second, runtime_type, flavor) in runtime_entries {
        store
            .create_entry(&a_descriptor_entry(
                name,
                Kind::Stable,
                *second,
                a_runtime_member(runtime_type, flavor)?,
            )?)
            .await?;
    }
    let mut entry = a_model_entry_of("AcmeLM-3B", 150, model_members)?;
    entry.members = NonEmptyVec::try_new(
        entry
            .members
            .into_inner()
            .into_iter()
            .enumerate()
            .map(|(index, member)| member.with_size_bytes((index == 0).then_some(9_000)))
            .collect(),
    )?;
    store.create_entry(&entry).await?;
    let (status, body) = read(state, &signer, &uri).await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    let expected_items = expected_items.iter().map(|name| json!(name)).collect();
    assert_eq!(
        field_of(&body["items"], "name"),
        Some(expected_items),
        "{body}"
    );
    let model = body["items"]
        .as_array()
        .and_then(|items| items.iter().find(|item| item["name"] == "AcmeLM-3B"));
    if let Some(model) = model {
        assert_eq!(model["descriptor_kind"], "model");
        assert_eq!(model["family"], "AcmeLM", "{body}");
        assert!(body["items"][0].get("family").is_none(), "{body}");
        assert_eq!(model["members"][0]["size_bytes"], 9_000, "{body}");
        assert_eq!(
            model["members"][1].get("size_bytes"),
            Some(&Value::Null),
            "{body}"
        );
        assert!(
            body["items"][0]["members"][0].get("size_bytes").is_none(),
            "{body}"
        );
    }
    let offered = model
        .and_then(|model| field_of(&model["members"], "selector"))
        .unwrap_or_default();
    let expected_offered: Vec<Value> = expected_offered.iter().map(|s| json!(s)).collect();
    assert_eq!(offered, expected_offered);
    assert_eq!(body["withheld"]["entry_count"], expected_withheld_entries);
    assert_eq!(body["withheld"]["member_count"], expected_withheld.len());
    let withheld = body["withheld"]["members"]
        .as_array()
        .map(|members| {
            members
                .iter()
                .map(|member| {
                    (
                        member["name"].clone(),
                        member["selector"].clone(),
                        member["reason_code"].clone(),
                        member["reason"].clone(),
                    )
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let expected_withheld: Vec<_> = expected_withheld
        .iter()
        .map(|(selector, reason)| {
            (
                json!("AcmeLM-3B"),
                json!(selector),
                json!("no_runtime"),
                json!(reason),
            )
        })
        .collect();
    assert_eq!(withheld, expected_withheld);
    crate::api_schema::assert_conforms("DescriptorCatalogShortList", &body)?;
    Ok(())
}

/// The Windows device's short list for each reader. acme's `x` shadows global
/// `x`, whose second member has no offer rule. acme's `Custom-1` has no offer
/// rule either. Only acme's `ovms-acme` loads the `openvino` model members, so
/// it also offers the global `GlobalLM` to acme. acme's hidden entry stays
/// absent. Only beta's reader sees beta's `y`.
#[rstest]
#[case::acme_member(
    "acme",
    &[
        ("x", "acme"),
        ("global/x", "global"),
        ("ovms-acme", "acme"),
        ("AcmeLM", "acme"),
        ("GlobalLM", "global"),
    ],
    &[("Custom-1", "acme", "no_rule"), ("global/x", "global", "no_rule")],
    1,
)]
#[case::edit_any_catalog_reads_its_own_org_only(
    "every_acme",
    &[
        ("x", "acme"),
        ("global/x", "global"),
        ("ovms-acme", "acme"),
        ("AcmeLM", "acme"),
        ("GlobalLM", "global"),
    ],
    &[("Custom-1", "acme", "no_rule"), ("global/x", "global", "no_rule")],
    1,
)]
#[case::beta_member(
    "beta",
    &[("y", "beta"), ("x", "global")],
    &[("x", "global", "no_rule"), ("GlobalLM", "global", "no_runtime")],
    1,
)]
#[case::unaffiliated(
    "none",
    &[("x", "global")],
    &[("x", "global", "no_rule"), ("GlobalLM", "global", "no_runtime")],
    1,
)]
#[tokio::test]
async fn short_list_adds_the_callers_org_entries(
    #[case] reader: &str,
    #[case] expected_items: &[(&str, &str)],
    #[case] expected_withheld: &[(&str, &str, &str)],
    #[case] expected_withheld_entries: usize,
) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut sql = sql_state_or_skip!(dir.path());
    let (uri, unaffiliated) = windows_device(&mut sql).await?;
    let state = &sql.state;
    let store = store_of(state)?;
    let acme = seed_org(state, "acme").await?.org_id;
    let beta = seed_org(state, "beta").await?.org_id;
    let acme_scope = CatalogScope::Org(acme.clone());
    let beta_scope = CatalogScope::Org(beta.clone());
    let entries = [
        (
            &beta_scope,
            a_descriptor_entry("y", Kind::HandMade, 400, a_member("b4", "windows-x64-cpu")?)?,
        ),
        (
            &acme_scope,
            a_descriptor_entry(
                "Custom-1",
                Kind::HandMade,
                300,
                a_member("b3", "linux-x64-rocm")?,
            )?,
        ),
        (
            &acme_scope,
            a_descriptor_entry(
                "Hidden-1",
                Kind::HandMade,
                250,
                a_member("b3", "windows-x64-cpu")?,
            )?,
        ),
        (
            &acme_scope,
            a_descriptor_entry("x", Kind::HandMade, 200, a_member("b2", "windows-x64-cpu")?)?,
        ),
        (
            &acme_scope,
            a_model_entry_of("AcmeLM", 150, &[("openvino", "AcmeLM-int4-ov", "int4")])?,
        ),
        (
            &CatalogScope::Global,
            a_model_entry_of("GlobalLM", 120, &[("openvino", "GlobalLM-int4-ov", "int4")])?,
        ),
        (
            &CatalogScope::Global,
            a_descriptor_entry("x", Kind::Stable, 100, a_member("b1", "windows-x64-cpu")?)?,
        ),
        (
            &acme_scope,
            a_descriptor_entry(
                "ovms-acme",
                Kind::HandMade,
                50,
                a_runtime_member("ovms", "windows-x64")?,
            )?,
        ),
    ];
    for (scope, mut entry) in entries {
        entry.scope = scope.clone();
        store.create_entry(&entry).await?;
    }
    store
        .set_state(&acme_scope, &CatalogName::try_new("x")?, EntryState::Pinned)
        .await?;
    store
        .append_members(
            &CatalogScope::Global,
            &CatalogName::try_new("x")?,
            NonEmptyVec::try_new(vec![a_member("b1", "linux-x64-rocm")?])?,
        )
        .await?;
    store
        .set_state(
            &acme_scope,
            &CatalogName::try_new("Hidden-1")?,
            EntryState::Hidden,
        )
        .await?;
    let signer = match reader {
        "none" => unaffiliated,
        org_reader => {
            let (org, permissions) = match org_reader {
                "acme" => (&acme, vec![UserPermission::ReadClients]),
                "beta" => (&beta, vec![UserPermission::ReadClients]),
                "every_acme" => (
                    &acme,
                    vec![UserPermission::ReadClients, UserPermission::EditAnyCatalog],
                ),
                other => anyhow::bail!("unknown reader {other}"),
            };
            let signer = registered_user(state, &permissions).await?;
            set_user_org(state, &signer.1, Some(org.clone())).await?;
            signer
        }
    };
    let label = |scope: &Value| match scope.as_str() {
        Some("global") => "global".to_owned(),
        Some(id) if id == acme.as_str() => "acme".to_owned(),
        Some(id) if id == beta.as_str() => "beta".to_owned(),
        other => format!("{other:?}"),
    };
    let (status, body) = read(state, &signer, &uri).await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    let items: Vec<(String, String)> = body["items"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|item| {
            (
                item["display_name"].as_str().unwrap_or_default().to_owned(),
                label(&item["scope"]),
            )
        })
        .collect();
    let expected: Vec<(String, String)> = expected_items
        .iter()
        .map(|(name, scope)| ((*name).to_owned(), (*scope).to_owned()))
        .collect();
    assert_eq!(items, expected, "{body}");
    let withheld: Vec<(String, String, String)> = body["withheld"]["members"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|member| {
            (
                member["display_name"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                label(&member["scope"]),
                member["reason_code"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
            )
        })
        .collect();
    let expected: Vec<(String, String, String)> = expected_withheld
        .iter()
        .map(|(name, scope, code)| ((*name).to_owned(), (*scope).to_owned(), (*code).to_owned()))
        .collect();
    assert_eq!(withheld, expected, "{body}");
    assert_eq!(body["withheld"]["member_count"], expected_withheld.len());
    assert_eq!(body["withheld"]["entry_count"], expected_withheld_entries);
    // Each selector names the entry as the caller sees it.
    let selectors_follow_display_names = body["items"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|item| {
            let prefix = format!("{}::", item["display_name"].as_str().unwrap_or_default());
            item["members"]
                .as_array()
                .into_iter()
                .flatten()
                .map(move |member| (prefix.clone(), member["selector"].clone()))
        })
        .chain(
            body["withheld"]["members"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|member| {
                    (
                        format!("{}::", member["display_name"].as_str().unwrap_or_default()),
                        member["selector"].clone(),
                    )
                }),
        )
        .all(|(prefix, selector)| selector.as_str().is_some_and(|s| s.starts_with(&prefix)));
    assert!(selectors_follow_display_names, "{body}");
    crate::api_schema::assert_conforms("DescriptorCatalogShortList", &body)?;
    Ok(())
}

/// Record one run of `digest` on `client` in the run evidence index, at
/// second `second`, with client version `version`.
async fn ran(
    state: &AppState,
    digest: &str,
    client: &str,
    failed: bool,
    second: i64,
    version: &str,
) -> anyhow::Result<()> {
    let index = state
        .run_evidence
        .as_deref()
        .context("the SQL state keeps the run evidence index")?;
    index
        .upsert(&[RunEvidenceRow::of_run(
            digest.into(),
            pipette_plan_types::ClientId::try_new(client)?,
            failed,
            RunMark {
                at: at_second(second)?,
                client_version: Some(version.into()),
            },
        )])
        .await
}

fn at_second(second: i64) -> anyhow::Result<jiff::Timestamp> {
    jiff::Timestamp::from_second(second).context("a valid time")
}

/// A Linux device that the offer rules offer the llama.cpp CUDA and CPU
/// builds, and a reader who may read it.
async fn linux_device(
    sql: &mut SqlState,
) -> anyhow::Result<(
    pipette_plan_types::ClientId,
    (
        ed25519_dalek::SigningKey,
        pipette_plan_types::UserId,
        pipette_plan_types::UserKeyId,
    ),
)> {
    let mut config = (*sql.state.config).clone();
    config
        .descriptor_catalog
        .offer_rules
        .extend(
            ["linux-x64-cuda-13", "linux-x64-cpu"].map(|flavor| OfferRule {
                runtime_type: pipette_plan_types::RuntimeType::LlamacppCliStockTools,
                flavor: Some(flavor.into()),
                requires: ["os:linux".to_owned()].into(),
                any_of: Vec::new(),
            }),
        );
    sql.state.config = std::sync::Arc::new(config);
    let state = &sql.state;
    let (_, client_id) = register_pending(state).await?;
    let mut client = state
        .client_store
        .get_client(&client_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("registered client missing"))?;
    client.device_profile.device_os_name = Some(NonEmptyTrimmedString::try_new("Linux")?);
    state.client_store.put_client(&client).await?;
    let signer = registered_user(state, &[UserPermission::ReadClients]).await?;
    Ok((client_id, signer))
}

/// The device resolves the CUDA member. The CPU member succeeded on the
/// device, and the CUDA member only failed there: the evidence of the CUDA
/// member shows no success. A hidden entry with a success stays out.
#[tokio::test]
async fn short_list_gives_the_resolved_member_its_own_run_evidence() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut sql = sql_state_or_skip!(dir.path());
    let (device, signer) = linux_device(&mut sql).await?;
    let state = &sql.state;
    let store = store_of(state)?;
    let cuda = a_member("b1", "linux-x64-cuda-13")?;
    let cpu = a_member("b1", "linux-x64-cpu")?;
    let model = a_model_member("gguf_text", "AcmeLM-3B-GGUF", "q4_0")?;
    let hidden = a_member("b2", "linux-x64-cpu")?;
    store
        .create_entry(&a_descriptor_entry(
            "llamacpp-b1",
            Kind::Stable,
            300,
            cuda.clone(),
        )?)
        .await?;
    store
        .append_members(
            &CatalogScope::Global,
            &CatalogName::try_new("llamacpp-b1")?,
            NonEmptyVec::try_new(vec![cpu.clone()])?,
        )
        .await?;
    store
        .create_entry(&a_descriptor_entry(
            "AcmeLM-3B",
            Kind::HandMade,
            200,
            model.clone(),
        )?)
        .await?;
    store
        .create_entry(&a_descriptor_entry(
            "Hidden-1",
            Kind::Stable,
            400,
            hidden.clone(),
        )?)
        .await?;
    store
        .set_state(
            &CatalogScope::Global,
            &CatalogName::try_new("Hidden-1")?,
            EntryState::Hidden,
        )
        .await?;
    let device = device.as_str();
    ran(state, cpu.digest(), device, false, 10, "v-cpu").await?;
    ran(state, cuda.digest(), device, true, 20, "v-fail").await?;
    ran(state, cuda.digest(), "ev1_other_b", false, 30, "v3").await?;
    ran(state, cuda.digest(), "ev1_other_c", false, 25, "v2").await?;
    ran(state, cuda.digest(), "ev1_other_c", true, 5, "v1").await?;
    ran(state, model.digest(), device, false, 15, "v-model").await?;
    ran(state, hidden.digest(), device, false, 40, "v-hidden").await?;

    let (status, body) = read(state, &signer, &format!("{BASE}/devices/{device}")).await?;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        field_of(&body["items"], "name"),
        Some(vec![json!("llamacpp-b1"), json!("AcmeLM-3B")]),
        "{body}"
    );
    let resolved = &body["items"][0]["members"][0];
    assert_eq!(resolved["selector"], "llamacpp-b1::linux-x64-cuda-13");
    assert_eq!(
        resolved["evidence"],
        json!({
            "this_device": {
                "last_success": null,
                "last_failure": {"at": at_second(20)?, "client_version": "v-fail"},
            },
            "any_device": {"last_success_at": at_second(30)?, "devices_with_success": 2},
        }),
        "{body}"
    );
    assert_eq!(
        body["items"][1]["members"][0]["evidence"],
        json!({
            "this_device": {
                "last_success": {"at": at_second(15)?, "client_version": "v-model"},
                "last_failure": null,
            },
            "any_device": {"last_success_at": at_second(15)?, "devices_with_success": 1},
        }),
        "{body}"
    );
    crate::api_schema::assert_conforms("DescriptorCatalogShortList", &body)?;
    Ok(())
}

/// A name lookup gives each member its evidence on every device only on
/// request, and only to a reader of the fleet.
#[tokio::test]
async fn name_lookup_gives_fleet_run_evidence_on_request() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let store = store_of(state)?;
    let cuda = a_member("b1", "linux-x64-cuda-13")?;
    store
        .create_entry(&a_descriptor_entry(
            "llamacpp-b1",
            Kind::Stable,
            300,
            cuda.clone(),
        )?)
        .await?;
    ran(state, cuda.digest(), "ev1_other_b", false, 30, "v3").await?;
    ran(state, cuda.digest(), "ev1_other_c", true, 35, "v4").await?;
    let reader = registered_user(state, &[UserPermission::ReadClients]).await?;
    let without_fleet = registered_user(state, &[]).await?;
    let names = format!("{BASE}/names?names=llamacpp-b1");
    let with_evidence = format!("{names}&evidence=true");

    let (status, body) = read(state, &reader, &with_evidence).await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["entries"][0]["members"][0]["evidence"],
        json!({"any_device": {"last_success_at": at_second(30)?, "devices_with_success": 1}}),
        "{body}"
    );
    crate::api_schema::assert_conforms("DescriptorEntryLookup", &body)?;
    let (status, body) = read(state, &reader, &names).await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body["entries"][0]["members"][0].get("evidence").is_none());
    assert_eq!(
        read(state, &without_fleet, &with_evidence).await?.0,
        StatusCode::FORBIDDEN
    );
    Ok(())
}

#[tokio::test]
async fn model_members_carry_their_parameter_counts_and_sizes() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let mut entry = a_model_entry_of(
        "AcmeLM-3B",
        50,
        &[
            ("gguf_text", "AcmeLM-3B-GGUF", "q4_0"),
            ("openvino", "AcmeLM-3B-ov", "int4"),
        ],
    )?;
    let [gguf, openvino]: [_; 2] = entry
        .members
        .into_inner()
        .try_into()
        .map_err(|_| anyhow::anyhow!("two members"))?;
    entry.members = NonEmptyVec::try_new(vec![gguf.with_size_bytes(Some(9_000)), openvino])?;
    store_of(state)?.create_entry(&entry).await?;
    state
        .model_params_store
        .put_model_params(&pipette_store_testkit::a_model_params("acmelm-3b", 3100)?)
        .await?;
    let signer = registered_user(state, &[]).await?;
    let (status, lookup) = read(state, &signer, &format!("{BASE}/names?names=AcmeLM-3B")).await?;
    assert_eq!(status, StatusCode::OK, "{lookup}");
    let (status, full) = read(
        state,
        &signer,
        &format!("{BASE}?descriptor_kind=model&members=true"),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{full}");
    for members in [
        &lookup["entries"][0]["members"],
        &full["items"][0]["members"],
    ] {
        assert_eq!(members[0]["model_key"], "acmelm-3b", "{members}");
        assert_eq!(
            members[0]["parameters"],
            json!({"total_millions": 3100, "active_millions": 3100})
        );
        assert_eq!(members[0]["size_bytes"], 9_000, "{members}");
        assert_eq!(members[1]["model_key"], "acmelm-3b-ov", "{members}");
        assert!(members[1].get("parameters").is_none(), "{members}");
        assert_eq!(
            members[1].get("size_bytes"),
            Some(&Value::Null),
            "{members}"
        );
    }
    let (_, compact) = read(state, &signer, &format!("{BASE}?descriptor_kind=model")).await?;
    assert!(compact["items"][0].get("members").is_none(), "{compact}");
    Ok(())
}

fn store_of(state: &AppState) -> anyhow::Result<&dyn DescriptorCatalogStore> {
    state
        .descriptor_catalog_store
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("SQL catalog"))
}

/// Two organizations, their members, and a server admin in neither. Global
/// `x` and acme's `x` share digest `shared`, with a global stable and a global
/// daily name. acme's `y` is tombstoned, so it does not shadow global `y`.
struct Scoped {
    acme: pipette_plan_types::OrgId,
    beta: pipette_plan_types::OrgId,
    acme_member: UserSigner,
    beta_member: UserSigner,
    admin: UserSigner,
    shared: String,
}

impl Scoped {
    fn reader(&self, who: &str) -> anyhow::Result<&UserSigner> {
        match who {
            "acme" => Ok(&self.acme_member),
            "beta" => Ok(&self.beta_member),
            "admin" => Ok(&self.admin),
            other => anyhow::bail!("unknown reader {other}"),
        }
    }

    /// `scope` as the table names it: `global`, `acme`, `beta`, or the raw
    /// value.
    fn scope_label(&self, scope: &Value) -> String {
        match scope.as_str() {
            Some("global") => "global".into(),
            Some(id) if id == self.acme.as_str() => "acme".into(),
            Some(id) if id == self.beta.as_str() => "beta".into(),
            other => format!("{other:?}"),
        }
    }
}

async fn scoped_catalog(state: &AppState) -> anyhow::Result<Scoped> {
    let store = store_of(state)?;
    let acme = seed_org(state, "acme").await?.org_id;
    let beta = seed_org(state, "beta").await?.org_id;
    let acme_member = registered_user(state, &[]).await?;
    set_user_org(state, &acme_member.1, Some(acme.clone())).await?;
    let beta_member = registered_user(state, &[]).await?;
    set_user_org(state, &beta_member.1, Some(beta.clone())).await?;
    let admin = registered_user(state, &[UserPermission::ManageAnyOrgs]).await?;
    let shared = a_member("b1", "macos-arm64")?;
    let other = a_member("b2", "macos-arm64")?;
    let acme_scope = CatalogScope::Org(acme.clone());
    for (scope, name, kind, second, member) in [
        (&acme_scope, "Org-Only-1", Kind::HandMade, 300, &other),
        (&acme_scope, "x", Kind::HandMade, 200, &shared),
        (&CatalogScope::Global, "x", Kind::HandMade, 100, &shared),
        (&acme_scope, "y", Kind::HandMade, 70, &other),
        (&CatalogScope::Global, "y", Kind::HandMade, 60, &other),
        (&CatalogScope::Global, "Stable-1", Kind::Stable, 50, &shared),
        (&CatalogScope::Global, "Daily-1", Kind::Daily, 40, &shared),
    ] {
        let mut entry = a_descriptor_entry(name, kind, second, member.clone())?;
        entry.scope = scope.clone();
        store.create_entry(&entry).await?;
    }
    store
        .set_state(
            &acme_scope,
            &CatalogName::try_new("y")?,
            EntryState::Tombstoned,
        )
        .await?;
    Ok(Scoped {
        acme,
        beta,
        acme_member,
        beta_member,
        admin,
        shared: shared.digest().to_owned(),
    })
}

fn displayed(fixture: &Scoped, rows: &Value) -> Vec<(String, String)> {
    rows.as_array()
        .into_iter()
        .flatten()
        .map(|row| {
            (
                row["display_name"].as_str().unwrap_or_default().to_owned(),
                fixture.scope_label(&row["scope"]),
            )
        })
        .collect()
}

/// The first member selector of each row.
fn first_selectors(rows: &Value) -> Vec<String> {
    rows.as_array()
        .into_iter()
        .flatten()
        .map(|row| {
            row.pointer("/member_summaries/0/selector")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned()
        })
        .collect()
}

/// The selector of each expected row: its display name and the one flavor of
/// the fixture's members.
fn selectors(expected: &[(&str, &str)]) -> Vec<String> {
    expected
        .iter()
        .map(|(name, _)| format!("{name}::macos-arm64"))
        .collect()
}

fn pairs(expected: &[(&str, &str)]) -> Vec<(String, String)> {
    expected
        .iter()
        .map(|(name, scope)| ((*name).to_owned(), (*scope).to_owned()))
        .collect()
}

const OUTSIDER_LIST: &[(&str, &str)] = &[
    ("x", "global"),
    ("y", "global"),
    ("Stable-1", "global"),
    ("Daily-1", "global"),
];
const OUTSIDER_NAMES: &[(&str, &str)] = &[("x", "global"), ("y", "global")];
const OUTSIDER_UNKNOWN: &[&str] = &["ACME/x", "Org-Only-1", "NoSuch/x", "GLOBAL/Missing"];
const OUTSIDER_DIGEST: &[(&str, &str)] = &[
    ("x", "global"),
    ("Stable-1", "global"),
    ("Daily-1", "global"),
];

/// Each reader sees the entries of its scopes, with the names that it reads.
/// A server admin without `edit_any_catalog` reads as an outsider.
#[rstest]
#[case::acme_member(
    "acme",
    &[
        ("Org-Only-1", "acme"),
        ("x", "acme"),
        ("global/x", "global"),
        ("y", "global"),
        ("Stable-1", "global"),
        ("Daily-1", "global"),
    ],
    &[("x", "acme"), ("global/x", "global"), ("Org-Only-1", "acme"), ("y", "global")],
    &["NoSuch/x", "GLOBAL/Missing"],
    &[("x", "acme"), ("global/x", "global"), ("Stable-1", "global"), ("Daily-1", "global")],
)]
#[case::beta_member(
    "beta",
    OUTSIDER_LIST,
    OUTSIDER_NAMES,
    OUTSIDER_UNKNOWN,
    OUTSIDER_DIGEST
)]
#[case::server_admin(
    "admin",
    OUTSIDER_LIST,
    OUTSIDER_NAMES,
    OUTSIDER_UNKNOWN,
    OUTSIDER_DIGEST
)]
#[tokio::test]
async fn reads_follow_the_reader_scope(
    #[case] who: &str,
    #[case] list: &[(&str, &str)],
    #[case] names: &[(&str, &str)],
    #[case] unknown: &[&str],
    #[case] digest: &[(&str, &str)],
) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let fixture = scoped_catalog(state).await?;
    let reader = fixture.reader(who)?;

    let (status, listed) = read(state, reader, BASE).await?;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(displayed(&fixture, &listed["items"]), pairs(list));
    assert_eq!(first_selectors(&listed["items"]), selectors(list));

    // `unknown` gives back each name as the caller wrote it.
    let query = "x,global/x,ACME/x,Org-Only-1,y,NoSuch/x,GLOBAL/Missing";
    let (status, named) = read(state, reader, &format!("{BASE}/names?names={query}")).await?;
    assert_eq!(status, StatusCode::OK, "{named}");
    assert_eq!(displayed(&fixture, &named["entries"]), pairs(names));
    assert_eq!(first_selectors(&named["entries"]), selectors(names));
    assert_eq!(named["unknown"], json!(unknown));

    let shared = &fixture.shared;
    let (status, hits) = read(state, reader, &format!("{BASE}/by-digest?digests={shared}")).await?;
    assert_eq!(status, StatusCode::OK, "{hits}");
    let hits = &hits["names"][shared];
    assert_eq!(displayed(&fixture, hits), pairs(digest));
    assert_eq!(
        hits.as_array()
            .into_iter()
            .flatten()
            .map(|hit| hit["selector"].as_str().unwrap_or_default())
            .collect::<Vec<_>>(),
        selectors(digest)
    );
    Ok(())
}

/// A holder of `edit_any_catalog` reads every organization. An affiliated
/// holder sees the entries of its own organization with bare names, and these
/// names shadow global names.
#[rstest]
#[case::unaffiliated(
    "admin",
    &[UserPermission::ManageAnyOrgs, UserPermission::EditAnyCatalog],
    &[
        ("acme/Org-Only-1", "acme"),
        ("beta/Foreign-1", "beta"),
        ("acme/x", "acme"),
        ("x", "global"),
        ("y", "global"),
        ("Stable-1", "global"),
        ("Daily-1", "global"),
    ],
    &[("x", "global"), ("beta/Foreign-1", "beta")],
    &[
        ("x", "global"),
        ("Stable-1", "global"),
        ("Daily-1", "global"),
        ("acme/x", "acme"),
        ("beta/Foreign-1", "beta"),
    ],
)]
#[case::affiliated(
    "acme",
    &[UserPermission::EditAnyCatalog],
    &[
        ("Org-Only-1", "acme"),
        ("beta/Foreign-1", "beta"),
        ("x", "acme"),
        ("global/x", "global"),
        ("y", "global"),
        ("Stable-1", "global"),
        ("Daily-1", "global"),
    ],
    &[("x", "acme"), ("beta/Foreign-1", "beta")],
    &[
        ("x", "acme"),
        ("global/x", "global"),
        ("Stable-1", "global"),
        ("Daily-1", "global"),
        ("beta/Foreign-1", "beta"),
    ],
)]
#[tokio::test]
async fn edit_any_catalog_reads_every_org(
    #[case] who: &str,
    #[case] grants: &[UserPermission],
    #[case] list: &[(&str, &str)],
    #[case] names: &[(&str, &str)],
    #[case] digest: &[(&str, &str)],
) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let fixture = scoped_catalog(state).await?;
    let mut foreign = a_descriptor_entry(
        "Foreign-1",
        Kind::HandMade,
        250,
        a_member("b1", "macos-arm64")?,
    )?;
    foreign.scope = CatalogScope::Org(fixture.beta.clone());
    store_of(state)?.create_entry(&foreign).await?;
    let reader = fixture.reader(who)?;
    grant_user(state, &reader.1, grants).await?;

    let (status, listed) = read(state, reader, BASE).await?;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(displayed(&fixture, &listed["items"]), pairs(list));

    let (status, beta_only) = read(state, reader, &format!("{BASE}?scope=beta")).await?;
    assert_eq!(status, StatusCode::OK, "{beta_only}");
    assert_eq!(
        displayed(&fixture, &beta_only["items"]),
        pairs(&[("beta/Foreign-1", "beta")])
    );

    // A bare `x` alone shows which scope the reader resolves it in.
    let (status, named) = read(
        state,
        reader,
        &format!("{BASE}/names?names=x,beta/Foreign-1"),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{named}");
    assert_eq!(displayed(&fixture, &named["entries"]), pairs(names));
    assert_eq!(named["unknown"], json!([]));

    let shared = &fixture.shared;
    let (status, hits) = read(state, reader, &format!("{BASE}/by-digest?digests={shared}")).await?;
    assert_eq!(status, StatusCode::OK, "{hits}");
    assert_eq!(displayed(&fixture, &hits["names"][shared]), pairs(digest));
    Ok(())
}

/// A service account never holds `edit_any_catalog`. With the name in its
/// stored set, it reads only its own organization.
#[tokio::test]
async fn a_service_account_never_reads_every_org() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let fixture = scoped_catalog(state).await?;
    let mut foreign = a_descriptor_entry(
        "Foreign-1",
        Kind::HandMade,
        250,
        a_member("b1", "macos-arm64")?,
    )?;
    foreign.scope = CatalogScope::Org(fixture.beta.clone());
    store_of(state)?.create_entry(&foreign).await?;
    let service = registered_user(state, &[UserPermission::EditAnyCatalog]).await?;
    make_service_account(state, &service.1, Some(fixture.acme.clone())).await?;

    let (status, listed) = read(state, &service, BASE).await?;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(
        displayed(&fixture, &listed["items"]),
        pairs(&[
            ("Org-Only-1", "acme"),
            ("x", "acme"),
            ("global/x", "global"),
            ("y", "global"),
            ("Stable-1", "global"),
            ("Daily-1", "global"),
        ])
    );

    let (status, body) = read(state, &service, &format!("{BASE}?scope=beta")).await?;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    Ok(())
}

/// The `scope` filter keeps one readable scope.
#[rstest]
#[case::global("acme", "scope=global", &["global/x", "y", "Stable-1", "Daily-1"])]
#[case::own_slug("acme", "scope=acme", &["Org-Only-1", "x"])]
#[case::own_slug_ignores_case("acme", "scope=ACME", &["Org-Only-1", "x"])]
#[case::outsider_global("beta", "scope=global", &["x", "y", "Stable-1", "Daily-1"])]
#[tokio::test]
async fn the_scope_filter_keeps_one_scope(
    #[case] who: &str,
    #[case] query: &str,
    #[case] expected: &[&str],
) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let fixture = scoped_catalog(state).await?;
    let (status, listed) = read(state, fixture.reader(who)?, &format!("{BASE}?{query}")).await?;
    assert_eq!(status, StatusCode::OK, "{listed}");
    let shown: Vec<String> = displayed(&fixture, &listed["items"])
        .into_iter()
        .map(|(name, _)| name)
        .collect();
    assert_eq!(shown, expected);
    Ok(())
}

/// The org id selects the same scope as the slug, and a page that ends on an
/// org entry resumes after it.
#[tokio::test]
async fn the_list_resumes_across_scopes() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let fixture = scoped_catalog(state).await?;
    let reader = &fixture.acme_member;
    let acme = &fixture.acme;
    let (status, by_id) = read(state, reader, &format!("{BASE}?scope={acme}")).await?;
    assert_eq!(status, StatusCode::OK, "{by_id}");
    assert_eq!(by_id["items"].as_array().map(Vec::len), Some(2));

    let (status, first) = read(state, reader, &format!("{BASE}?limit=2")).await?;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["next_cursor"], json!(format!("{acme}/x")));
    let cursor = first["next_cursor"].as_str().unwrap_or_default();
    let (status, rest) = read(state, reader, &format!("{BASE}?cursor={cursor}")).await?;
    assert_eq!(status, StatusCode::OK, "{rest}");
    let shown: Vec<String> = displayed(&fixture, &rest["items"])
        .into_iter()
        .map(|(name, _)| name)
        .collect();
    assert_eq!(shown, ["global/x", "y", "Stable-1", "Daily-1"]);

    // An outsider cannot resume from a cursor in a scope that it cannot read.
    let (status, _) = read(
        state,
        &fixture.beta_member,
        &format!("{BASE}?cursor={cursor}"),
    )
    .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    Ok(())
}

#[rstest]
#[case::other_org("beta", "?scope=acme", StatusCode::NOT_FOUND)]
#[case::server_admin("admin", "?scope=acme", StatusCode::NOT_FOUND)]
#[case::unknown_org("acme", "?scope=nosuch", StatusCode::NOT_FOUND)]
#[case::malformed_scope("acme", "?scope=not%20a%20slug", StatusCode::BAD_REQUEST)]
#[case::malformed_name("acme", "/names?names=acme/team/x", StatusCode::BAD_REQUEST)]
#[case::malformed_qualifier("acme", "/names?names=not%20a%20slug/x", StatusCode::BAD_REQUEST)]
#[tokio::test]
async fn scoped_reads_refuse(
    #[case] who: &str,
    #[case] path: &str,
    #[case] expected: StatusCode,
) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let fixture = scoped_catalog(state).await?;
    let (status, body) = read(state, fixture.reader(who)?, &format!("{BASE}{path}")).await?;
    assert_eq!(status, expected, "{body}");
    Ok(())
}

async fn read(
    state: &AppState,
    signer: &UserSigner,
    uri: &str,
) -> anyhow::Result<(StatusCode, Value)> {
    let response = signed_empty(state, signer, "GET", uri).await?;
    let status = response.status();
    Ok((status, body_json(response).await?))
}

#[rstest]
#[case::kind("kind=daily", "Daily-1")]
#[case::state("state=hidden", "Hidden-1")]
#[case::runtime_type("descriptor_kind=runtime&type=apple_foundation", "Apple-1")]
#[case::prefix_ignores_case("prefix=dAi", "Daily-1")]
#[case::model_kind("descriptor_kind=model", "AcmeLM-3B")]
#[case::second_model_type("type=mlx", "AcmeLM-3B")]
#[tokio::test]
async fn filters(#[case] query: &str, #[case] expected: &str) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let store = store_of(state)?;
    for (name, kind, version) in [
        ("Daily-1", Kind::Daily, "b1"),
        ("Hidden-1", Kind::Stable, "b2"),
    ] {
        let entry = a_descriptor_entry(name, kind, 200, a_member(version, "macos-arm64")?)?;
        store.create_entry(&entry).await?;
    }
    store
        .set_state(
            &pipette_plan_types::CatalogScope::Global,
            &CatalogName::try_new("Hidden-1")?,
            EntryState::Hidden,
        )
        .await?;
    let apple = pipette_plan_types::DescriptorMember::new(
        serde_json::from_value(json!({"type":"apple_foundation"}))?,
        jiff::Timestamp::now(),
    )?;
    store
        .create_entry(&a_descriptor_entry("Apple-1", Kind::HandMade, 100, apple)?)
        .await?;
    store.create_entry(&a_model_entry()?).await?;
    let signer = registered_user(state, &[]).await?;
    let (status, page) = read(state, &signer, &format!("{BASE}?{query}")).await?;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(page["items"].as_array().map(Vec::len), Some(1), "{page}");
    assert_eq!(page["items"][0]["name"], expected);
    Ok(())
}

fn a_model_entry() -> anyhow::Result<pipette_plan_types::DescriptorEntry> {
    a_model_entry_of(
        "AcmeLM-3B",
        50,
        &[
            ("gguf_text", "AcmeLM-3B-GGUF", "q4_0"),
            ("mlx", "AcmeLM-3B-MLX-4bit", "4bit"),
        ],
    )
}

#[tokio::test]
async fn a_model_entry_reads_with_its_member_keys() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let store = store_of(state)?;
    let entry = a_model_entry()?;
    store.create_entry(&entry).await?;
    let signer = registered_user(state, &[]).await?;
    let (status, full) = read(state, &signer, &format!("{BASE}?members=true")).await?;
    assert_eq!(status, StatusCode::OK, "{full}");
    let row = &full["items"][0];
    assert_eq!(row["descriptor_kind"], "model");
    assert_eq!(row["family"], "AcmeLM", "{full}");
    assert_eq!(row["descriptor_types"], json!(["gguf_text", "mlx"]));
    assert_eq!(
        row["member_summaries"],
        json!([
            {
                "selector": "AcmeLM-3B::gguf::q4_0",
                "member_key": {"kind": "model", "format": "gguf", "quantization": "q4_0"}
            },
            {
                "selector": "AcmeLM-3B::mlx::4bit",
                "member_key": {"kind": "model", "format": "mlx", "quantization": "4bit"}
            }
        ])
    );
    assert!(row["members"][1].get("coverage").is_none(), "{row}");
    assert_eq!(row["members"][1]["descriptor"]["type"], "mlx");

    let digest = entry.members.last().digest().to_owned();
    let (_, by_digest) = read(
        state,
        &signer,
        &format!("{BASE}/by-digest?digests={digest}"),
    )
    .await?;
    let hit = &by_digest["names"][&digest][0];
    assert_eq!(hit["selector"], "AcmeLM-3B::mlx::4bit", "{by_digest}");
    assert_eq!(hit["descriptor_kind"], "model");
    Ok(())
}

#[tokio::test]
async fn list_paging_members_and_states() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut sql = sql_state_or_skip!(dir.path());
    let mut config = (*sql.state.config).clone();
    config.descriptor_catalog.offer_rules.push(OfferRule {
        runtime_type: pipette_plan_types::RuntimeType::LlamacppCliStockTools,
        flavor: Some("macos-arm64".into()),
        requires: ["os:macos".to_owned()].into(),
        any_of: Vec::new(),
    });
    sql.state.config = std::sync::Arc::new(config);
    let state = &sql.state;
    let store = store_of(state)?;
    for (name, second, version, flavor) in [
        ("Alpha-1", 300, "b1", "macos-arm64"),
        ("Beta-1", 300, "b2", "linux-x64-rocm"),
        ("Hidden-1", 200, "b3", "macos-arm64"),
        ("Gone-1", 100, "b4", "macos-arm64"),
    ] {
        store
            .create_entry(&a_descriptor_entry(
                name,
                Kind::Stable,
                second,
                a_member(version, flavor)?,
            )?)
            .await?;
    }
    store
        .set_state(
            &pipette_plan_types::CatalogScope::Global,
            &CatalogName::try_new("Hidden-1")?,
            EntryState::Hidden,
        )
        .await?;
    store
        .set_state(
            &pipette_plan_types::CatalogScope::Global,
            &CatalogName::try_new("Gone-1")?,
            EntryState::Tombstoned,
        )
        .await?;
    let signer = registered_user(state, &[]).await?;
    let (status, list) = read(state, &signer, BASE).await?;
    assert_eq!(status, StatusCode::OK, "{list}");
    let items = list["items"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("items"))?;
    assert_eq!(
        items
            .iter()
            .map(|row| row["name"].as_str().unwrap_or_default())
            .collect::<Vec<_>>(),
        ["Alpha-1", "Beta-1", "Hidden-1"]
    );
    assert_eq!(items[0]["member_count"], 1);
    assert_eq!(items[0]["descriptor_kind"], "runtime");
    assert_eq!(
        items[0]["descriptor_types"],
        json!(["llamacpp_cli_stock_tools"])
    );
    assert_eq!(items[0]["member_summaries"][0]["coverage"], "covered");
    assert_eq!(items[1]["member_summaries"][0]["coverage"], "no_rule");
    assert_eq!(
        items[0]["member_summaries"][0]["member_key"],
        json!({"kind":"runtime","flavor":"macos-arm64"})
    );
    assert_eq!(
        items[0]["member_summaries"][0]["selector"],
        "Alpha-1::macos-arm64"
    );
    assert!(items[0].get("members").is_none());
    let (_, full) = read(state, &signer, &format!("{BASE}?members=true")).await?;
    assert_eq!(full["items"][0]["members"][0]["coverage"], "covered");
    assert!(full["items"][0]["members"][0]["descriptor"].is_object());
    assert_eq!(
        full["items"][0]["members"][0]["member_key"],
        json!({"kind":"runtime","flavor":"macos-arm64"})
    );

    let mut cursor: Option<String> = None;
    let mut names = Vec::new();
    loop {
        let uri = cursor.as_deref().map_or_else(
            || format!("{BASE}?limit=1"),
            |cursor: &str| format!("{BASE}?limit=1&cursor={cursor}"),
        );
        let (_, page) = read(state, &signer, &uri).await?;
        names.push(
            page["items"][0]["name"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
        );
        cursor = page["next_cursor"].as_str().map(str::to_owned);
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(names, ["Alpha-1", "Beta-1", "Hidden-1"]);
    let (_, models) = read(
        state,
        &signer,
        &format!("{BASE}?descriptor_kind=model&type=gguf_text"),
    )
    .await?;
    assert_eq!(models["items"], json!([]));
    Ok(())
}

#[tokio::test]
async fn name_and_digest_lookups() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let store = store_of(state)?;
    let member = a_member("b1", "macos-arm64")?;
    let digest = member.digest().to_owned();
    for (name, kind) in [
        ("Stable-1", Kind::Stable),
        ("Daily-1", Kind::Daily),
        ("Made-1", Kind::HandMade),
        ("Gone-1", Kind::Stable),
    ] {
        store
            .create_entry(&a_descriptor_entry(name, kind, 100, member.clone())?)
            .await?;
    }
    store
        .set_state(
            &pipette_plan_types::CatalogScope::Global,
            &CatalogName::try_new("Stable-1")?,
            EntryState::Hidden,
        )
        .await?;
    store
        .set_state(
            &pipette_plan_types::CatalogScope::Global,
            &CatalogName::try_new("Gone-1")?,
            EntryState::Tombstoned,
        )
        .await?;
    let signer = registered_user(state, &[]).await?;
    let (_, by_name) = read(
        state,
        &signer,
        &format!("{BASE}/names?names=stable-1,STABLE-1,Gone-1,Missing-1"),
    )
    .await?;
    assert_eq!(
        by_name["entries"].as_array().map(Vec::len),
        Some(1),
        "{by_name}"
    );
    assert_eq!(by_name["entries"][0]["name"], "Stable-1");
    assert!(by_name["entries"][0]["members"].is_array());
    assert_eq!(by_name["unknown"], json!(["Gone-1", "Missing-1"]));
    let unknown_digest = "0".repeat(64);
    let (_, by_digest) = read(
        state,
        &signer,
        &format!("{BASE}/by-digest?digests={digest},{unknown_digest}"),
    )
    .await?;
    let hits = by_digest["names"][&digest]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("digest hits: {by_digest}"))?;
    assert_eq!(
        hits.iter()
            .map(|hit| hit["name"].as_str().unwrap_or_default())
            .collect::<Vec<_>>(),
        ["Made-1", "Stable-1", "Daily-1"]
    );
    assert_eq!(hits[0]["selector"], "Made-1::macos-arm64");
    assert_eq!(
        hits[0]["member_key"],
        json!({"kind":"runtime","flavor":"macos-arm64"})
    );
    assert_eq!(hits[0]["descriptor_kind"], "runtime");
    assert!(by_digest["names"].get(&unknown_digest).is_none());
    Ok(())
}

#[rstest]
#[case::unknown_cursor(format!("{BASE}?cursor=no-such-entry"))]
#[case::tombstoned_state(format!("{BASE}?state=tombstoned"))]
#[case::model_type_as_runtime(format!("{BASE}?descriptor_kind=runtime&type=gguf_text"))]
#[case::names_missing(format!("{BASE}/names"))]
#[case::names_over_cap(format!("{BASE}/names?names={}", vec!["a"; 101].join(",")))]
#[case::digests_missing(format!("{BASE}/by-digest"))]
#[case::digest_invalid(format!("{BASE}/by-digest?digests=invalid"))]
#[case::digests_over_cap(format!("{BASE}/by-digest?digests={}", vec!["0".repeat(64); 101].join(",")))]
#[tokio::test]
async fn rejects_bad_query(#[case] uri: String) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let signer = registered_user(&sql.state, &[]).await?;
    let (status, body) = read(&sql.state, &signer, &uri).await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    Ok(())
}

#[rstest]
#[case::list(BASE.to_owned())]
#[case::for_device(format!("{BASE}/devices/ev1_unknown"))]
#[case::names(format!("{BASE}/names?names=foo"))]
#[case::by_digest(format!("{BASE}/by-digest?digests={}", "0".repeat(64)))]
#[tokio::test]
async fn no_database_returns_404(#[case] uri: String) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    setup_benchmarks(dir.path())?;
    let state = make_object_state(dir.path()).await?;
    let signer = registered_user(&state, &[UserPermission::ReadClients]).await?;
    let (status, body) = read(&state, &signer, &uri).await?;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    Ok(())
}

#[tokio::test]
async fn org_write_routes_gate_before_the_missing_catalog() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    setup_benchmarks(dir.path())?;
    let state = make_object_state(dir.path()).await?;
    let org = seed_org(&state, "acme").await?.org_id;
    let member = registered_user(&state, &[UserPermission::EditCatalog]).await?;
    set_user_org(&state, &member.1, Some(org.clone())).await?;
    let ungated = registered_user(&state, &[]).await?;
    set_user_org(&state, &ungated.1, Some(org.clone())).await?;
    let base = format!("/api/v1/orgs/{org}/descriptor-catalog");
    assert_eq!(
        signed_json(&state, &ungated, "POST", &base, &create_body("Fork", "b1"))
            .await?
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        signed_json(&state, &member, "POST", &base, &create_body("Fork", "b1"))
            .await?
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        signed_json(
            &state,
            &member,
            "POST",
            &format!("{base}/Fork/members"),
            &json!({"runtime": runtime("b1", "macos-x64")})
        )
        .await?
        .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        signed_json(
            &state,
            &member,
            "POST",
            &format!("{base}/Fork/state"),
            &json!({"action":"pin"})
        )
        .await?
        .status(),
        StatusCode::NOT_FOUND
    );
    Ok(())
}

/// The commit of every repository on [`model_hub`].
const COMMIT: &str = "cccccccccccccccccccccccccccccccccccccccc";

/// Public, gated, private and rate-limited model repositories.
async fn model_hub() -> anyhow::Result<MockHub> {
    let gguf = || vec![MockFile::lfs("m.gguf", &[1; 16])];
    let repo = |public, gate, files| MockRepo {
        commit: COMMIT.to_owned(),
        files,
        public,
        rate_limited: false,
        gate,
    };
    MockHub::start(HashMap::from([
        (
            "acme/Public-GGUF".to_owned(),
            repo(true, MockGate::Open, gguf()),
        ),
        (
            "acme/Other-GGUF".to_owned(),
            repo(true, MockGate::Open, gguf()),
        ),
        (
            "acme/Public-MLX".to_owned(),
            repo(
                true,
                MockGate::Open,
                vec![
                    MockFile::git("config.json", b"{}"),
                    MockFile::lfs("model.safetensors", &[2; 16]),
                ],
            ),
        ),
        (
            "acme/Gated-GGUF".to_owned(),
            repo(true, MockGate::Gated("manual"), gguf()),
        ),
        (
            "acme/Private-GGUF".to_owned(),
            repo(false, MockGate::Open, gguf()),
        ),
        (
            "acme/Limited-GGUF".to_owned(),
            MockRepo {
                rate_limited: true,
                ..repo(true, MockGate::Open, gguf())
            },
        ),
        (
            "acme/Sizeless-GGUF".to_owned(),
            repo(
                true,
                MockGate::Open,
                vec![MockFile::lfs("m.gguf", &[1; 16]).sizeless()],
            ),
        ),
    ]))
    .await
}

fn gguf_model(repo_name: &str) -> Value {
    json!({
        "type": "gguf_text", "source": "huggingface", "org": "acme",
        "repo_name": repo_name, "path": "m.gguf",
    })
}

fn model_body(name: &str, quantization: &str, model: Value) -> Value {
    json!({"name": name, "models": [{"quantization": quantization, "model": model}]})
}

async fn vault_model_resource(
    state: &AppState,
    org_id: &OrgId,
    origin: bool,
) -> anyhow::Result<Value> {
    let owner = PrincipalOwner::Org {
        org_id: org_id.clone(),
    };
    let sha256 = vault_blob_sha256()?;
    let key = blob_key(&owner, &sha256)?;
    state
        .vault_store
        .put_blob(&key, &sha256, blob_body(VAULT_BLOB))
        .await?;
    let mut resource = vault_resource_for(owner, sha256.clone(), VAULT_BLOB.len() as u64)?;
    if origin {
        resource.origin = Some(a_huggingface_origin()?);
    }
    state.vault_store.put_resource(&resource).await?;
    Ok(json!({
        "type": "gguf_text", "source": "vault_url",
        "url": format!("/vault/resources/{}/content", resource.resource_id),
        "principal_id": org_id, "sha256": sha256,
    }))
}

async fn vault_runtime_resource(state: &AppState, owner: PrincipalOwner) -> anyhow::Result<Value> {
    let sha256 = vault_blob_sha256()?;
    let key = blob_key(&owner, &sha256)?;
    state
        .vault_store
        .put_blob(&key, &sha256, blob_body(VAULT_BLOB))
        .await?;
    let resource = vault_resource_for(owner.clone(), sha256.clone(), VAULT_BLOB.len() as u64)?;
    state.vault_store.put_resource(&resource).await?;
    Ok(json!({
        "type": "llamacpp_cli_stock_tools", "source": "vault_remote_archive",
        "url": format!("/vault/resources/{}/content", resource.resource_id),
        "principal_id": owner.label(),
        "custom_label": resource.name.to_string(), "flavor": "macos-arm64",
    }))
}

/// The 400 body for a write of `body` that names `resource`, with the resource
/// id masked, so that the refusals for two resources compare.
async fn masked_refusal(
    state: &AppState,
    signer: &UserSigner,
    path: &str,
    body: &Value,
    resource: &Value,
) -> anyhow::Result<String> {
    let response = signed_json(state, signer, "POST", path, body).await?;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let resource_id = pipette_pipeline::vault_check::named_resources(resource)
        .into_iter()
        .next()
        .context("vault resource")?;
    Ok(body_json(response)
        .await?
        .to_string()
        .replace(&resource_id.to_string(), "RESOURCE"))
}

#[tokio::test]
async fn an_org_vault_runtime_names_rows_and_checks_each_owner() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let acme = seed_org(state, "acme").await?.org_id;
    let other = seed_org(state, "other").await?.org_id;
    let member = registered_user(state, &[UserPermission::EditCatalog]).await?;
    set_user_org(state, &member.1, Some(acme.clone())).await?;
    let admin = registered_user(state, &[UserPermission::EditAnyCatalog]).await?;
    let uri = format!("/api/v1/orgs/{acme}/descriptor-catalog");
    let runtime = vault_runtime_resource(
        state,
        PrincipalOwner::Org {
            org_id: acme.clone(),
        },
    )
    .await?;
    let mut unlabelled = runtime.clone();
    unlabelled
        .as_object_mut()
        .context("runtime object")?
        .remove("custom_label");
    let digest = descriptor_digest(&unlabelled)?;
    assert_eq!(
        digest,
        descriptor_sha256(&pipette_plan_types::canonical_json(&runtime))
    );
    let response = signed_json(
        state,
        &member,
        "POST",
        &uri,
        &json!({"name": "Vault Runtime", "runtimes": [runtime.clone()]}),
    )
    .await?;
    assert_eq!(response.status(), StatusCode::CREATED);
    assert_eq!(body_json(response).await?["members"][0]["digest"], digest);

    let mut second = runtime.clone();
    second["flavor"] = json!("linux-x64");
    let response = signed_json(
        state,
        &member,
        "POST",
        &format!("{uri}/Vault%20Runtime/members"),
        &json!({"runtime": second}),
    )
    .await?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        body_json(response).await?["members"]
            .as_array()
            .map(Vec::len),
        Some(2)
    );
    let resource_id = pipette_pipeline::vault_check::named_resources(&runtime)
        .into_iter()
        .next()
        .context("runtime resource")?;
    state.vault_store.delete_resource(&resource_id).await?;
    let (status, names) = read(
        state,
        &member,
        &format!("{BASE}/by-digest?digests={digest}"),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(names["names"][&digest][0]["name"], "Vault Runtime");

    // The resource of `runtime` is gone. A resource outside the organization
    // gets the same refusal, so a refusal does not show that the resource exists.
    let writes = |resource: &Value| {
        [
            (
                uri.clone(),
                json!({"name": "Foreign", "runtimes": [resource.clone()]}),
            ),
            (
                format!("{uri}/Vault%20Runtime/members"),
                json!({"runtime": resource.clone()}),
            ),
        ]
    };
    let unknown = futures::future::try_join_all(
        writes(&runtime)
            .iter()
            .map(|(path, body)| masked_refusal(state, &member, path, body, &runtime)),
    )
    .await?;
    let foreign = vault_runtime_resource(state, PrincipalOwner::Org { org_id: other }).await?;
    for ((path, body), unknown) in writes(&foreign).iter().zip(&unknown) {
        assert_eq!(
            &masked_refusal(state, &member, path, body, &foreign).await?,
            unknown
        );
    }
    let (path, body) = &writes(&foreign)[0];
    assert_eq!(
        masked_refusal(state, &admin, path, body, &foreign).await?,
        unknown[0]
    );
    Ok(())
}

/// A SQL state that pins against `hub`, the `acme` org's uri, and a member of
/// `acme` that holds `edit_catalog`.
async fn model_writer(
    dir: &std::path::Path,
    hub: &MockHub,
) -> anyhow::Result<Option<(SqlState, String, UserSigner)>> {
    let Some(sql) = seeded_sql_state_with_hf_endpoint(dir, hub.endpoint.as_str()).await? else {
        return Ok(None);
    };
    let acme = seed_org(&sql.state, "acme").await?.org_id;
    let member = registered_user(&sql.state, &[UserPermission::EditCatalog]).await?;
    set_user_org(&sql.state, &member.1, Some(acme.clone())).await?;
    Ok(Some((
        sql,
        format!("/api/v1/orgs/{acme}/descriptor-catalog"),
        member,
    )))
}

#[tokio::test]
async fn an_org_vault_model_names_its_plan_and_verified_result_alias() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let hub = model_hub().await?;
    let Some((sql, uri, member)) = model_writer(dir.path(), &hub).await? else {
        return Ok(());
    };
    let state = &sql.state;
    let org_id: OrgId = uri
        .split('/')
        .nth(4)
        .context("the org catalog path carries its id")?
        .parse()?;
    let mut vault_model = vault_model_resource(state, &org_id, true).await?;
    let planned_digest = descriptor_digest(&vault_model)?;
    vault_model["custom_label"] = json!("private checkpoint");
    let alias = json!({
        "type": "gguf_text", "source": "huggingface", "org": "LiquidAI",
        "repo_name": "LFM2-700M-GGUF", "revision": "a".repeat(40),
        "path": "LFM2-700M-Q4_0.gguf",
    });
    let result_digest = descriptor_digest(&alias)?;
    let response = signed_json(
        state,
        &member,
        "POST",
        &uri,
        &model_body("VaultLM", "q4_0", vault_model),
    )
    .await?;
    assert_eq!(response.status(), StatusCode::CREATED);
    let entry = body_json(response).await?;
    assert_eq!(entry["members"][0]["digest"], planned_digest);
    assert_eq!(hub.revision_requests(), 0);

    let (status, hits) = read(
        state,
        &member,
        &format!("{BASE}/by-digest?digests={planned_digest},{result_digest}"),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    for digest in [&planned_digest, &result_digest] {
        assert_eq!(
            hits["names"][digest][0]["selector"], "VaultLM::gguf::q4_0",
            "{hits}"
        );
    }

    let other_member = vault_model_resource(state, &org_id, false).await?;
    let other_digest = descriptor_digest(&other_member)?;
    let response = signed_json(
        state,
        &member,
        "POST",
        &format!("{uri}/VaultLM/members"),
        &json!({"model": other_member, "quantization": "q8_0"}),
    )
    .await?;
    assert_eq!(response.status(), StatusCode::OK);
    let (status, hits) = read(
        state,
        &member,
        &format!("{BASE}/by-digest?digests={other_digest}"),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        hits["names"][&other_digest][0]["selector"],
        "VaultLM::gguf::q8_0"
    );

    let outsider = registered_user(state, &[]).await?;
    let (status, hidden) = read(
        state,
        &outsider,
        &format!("{BASE}/by-digest?digests={planned_digest},{result_digest}"),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(hidden["names"], json!({}));

    let missing = vault_model_resource(state, &org_id, false).await?;
    let missing_id = pipette_pipeline::vault_check::named_resources(&missing)
        .into_iter()
        .next()
        .context("model resource")?;
    state.vault_store.delete_resource(&missing_id).await?;
    let unknown = masked_refusal(
        state,
        &member,
        &uri,
        &model_body("ForeignLM", "q4_0", missing.clone()),
        &missing,
    )
    .await?;
    let other = seed_org(state, "other").await?.org_id;
    let foreign = vault_model_resource(state, &other, false).await?;
    let body = model_body("ForeignLM", "q4_0", foreign.clone());
    assert_eq!(
        masked_refusal(state, &member, &uri, &body, &foreign).await?,
        unknown
    );
    Ok(())
}

#[tokio::test]
async fn invalid_model_write_targets_do_not_call_hugging_face() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let hub = model_hub().await?;
    let Some((sql, uri, member)) = model_writer(dir.path(), &hub).await? else {
        return Ok(());
    };
    let state = &sql.state;
    let response = signed_json(state, &member, "POST", &uri, &create_body("Taken", "b1")).await?;
    assert_eq!(response.status(), StatusCode::CREATED);

    let model = gguf_model("Public-GGUF");
    let response = signed_json(
        state,
        &member,
        "POST",
        &uri,
        &model_body("Taken", "q4_0", model.clone()),
    )
    .await?;
    assert_eq!(response.status(), StatusCode::CONFLICT);

    let member_body = json!({"model": model, "quantization": "q4_0"});
    let response = signed_json(
        state,
        &member,
        "POST",
        &format!("{uri}/Absent/members"),
        &member_body,
    )
    .await?;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let response = signed_json(
        state,
        &member,
        "POST",
        &format!("{uri}/Taken/members"),
        &member_body,
    )
    .await?;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let org_id: OrgId = uri
        .split('/')
        .nth(4)
        .context("the org catalog path carries its id")?
        .parse()?;
    store_of(state)?
        .set_state(
            &CatalogScope::Org(org_id),
            &CatalogName::try_new("Taken")?,
            EntryState::Tombstoned,
        )
        .await?;
    let response = signed_json(
        state,
        &member,
        "POST",
        &format!("{uri}/Taken/members"),
        &member_body,
    )
    .await?;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert_eq!(hub.revision_requests(), 0);
    Ok(())
}

#[rstest]
#[case::public_at_main("Public-GGUF", None, StatusCode::CREATED, "")]
#[case::public_at_commit("Public-GGUF", Some(COMMIT), StatusCode::CREATED, "")]
#[case::gated("Gated-GGUF", None, StatusCode::BAD_REQUEST, "is a gated repository")]
#[case::private("Private-GGUF", None, StatusCode::BAD_REQUEST, "without a token")]
#[case::rate_limited("Limited-GGUF", None, StatusCode::BAD_GATEWAY, "")]
#[case::missing_size("Sizeless-GGUF", None, StatusCode::BAD_GATEWAY, "")]
#[tokio::test]
async fn an_org_model_entry_pins_a_public_model(
    #[case] repo_name: &str,
    #[case] revision: Option<&str>,
    #[case] status: StatusCode,
    #[case] refusal: &str,
) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let hub = model_hub().await?;
    let Some((sql, uri, member)) = model_writer(dir.path(), &hub).await? else {
        return Ok(());
    };
    let mut model = gguf_model(repo_name);
    if let (Some(revision), Some(object)) = (revision, model.as_object_mut()) {
        object.insert("revision".to_owned(), json!(revision));
    }
    let body = model_body("AcmeLM", "q4_0", model);
    super::api_schema::assert_conforms("CreateDescriptorEntryRequest", &body)?;
    let response = signed_json(&sql.state, &member, "POST", &uri, &body).await?;
    assert_eq!(response.status(), status);
    let answer = body_json(response).await?;
    if status == StatusCode::CREATED {
        // A branch resolves to its commit, which the member holds.
        assert_eq!(
            answer["members"][0]["descriptor"]["revision"], COMMIT,
            "{answer}"
        );
        assert_eq!(
            answer["members"][0]["selector"], "AcmeLM::gguf::q4_0",
            "{answer}"
        );
    } else {
        let error = answer["error"].as_str().unwrap_or_default();
        assert!(error.contains(refusal), "{answer}");
    }
    Ok(())
}

#[rstest]
#[case::another_format(json!({"model": {"type": "mlx", "source": "huggingface", "org": "acme", "repo_name": "Public-MLX"}, "quantization": "4bit"}), StatusCode::OK)]
#[case::same_format_and_quantization(json!({"model": gguf_model("Other-GGUF"), "quantization": "q4_0"}), StatusCode::CONFLICT)]
#[case::a_runtime(json!({"runtime": runtime("b1", "macos-arm64")}), StatusCode::BAD_REQUEST)]
#[case::gated(json!({"model": gguf_model("Gated-GGUF"), "quantization": "q8_0"}), StatusCode::BAD_REQUEST)]
#[case::no_quantization(json!({"model": gguf_model("Public-GGUF")}), StatusCode::BAD_REQUEST)]
#[tokio::test]
async fn an_org_model_entry_appends_a_model_member(
    #[case] member_body: Value,
    #[case] status: StatusCode,
) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let hub = model_hub().await?;
    let Some((sql, uri, member)) = model_writer(dir.path(), &hub).await? else {
        return Ok(());
    };
    let mut body = model_body("AcmeLM", "q4_0", gguf_model("Public-GGUF"));
    body["family"] = json!("Acme");
    let response = signed_json(&sql.state, &member, "POST", &uri, &body).await?;
    assert_eq!(response.status(), StatusCode::CREATED);
    super::api_schema::assert_conforms("CreateDescriptorEntryRequest", &body)?;
    assert_eq!(body_json(response).await?["family"], "Acme");
    super::api_schema::assert_conforms("AddDescriptorMemberRequest", &member_body)?;
    let response = signed_json(
        &sql.state,
        &member,
        "POST",
        &format!("{uri}/AcmeLM/members"),
        &member_body,
    )
    .await?;
    assert_eq!(response.status(), status);
    if status == StatusCode::OK {
        let entry = body_json(response).await?;
        assert_eq!(
            entry["members"][1]["selector"], "AcmeLM::mlx::4bit",
            "{entry}"
        );
        assert_eq!(
            entry["members"][1]["descriptor"]["revision"], COMMIT,
            "{entry}"
        );
    }
    Ok(())
}

#[rstest]
#[case::both(json!({"name": "Fork", "runtimes": [runtime("b1", "macos-arm64")], "models": [{"quantization": "q4_0", "model": gguf_model("Public-GGUF")}]}))]
#[case::neither(json!({"name": "Fork"}))]
#[case::runtime_family(json!({"name": "Fork", "runtimes": [runtime("b1", "macos-arm64")], "family": "Fork"}))]
#[tokio::test]
async fn an_org_entry_has_one_kind_of_member(#[case] body: Value) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let hub = model_hub().await?;
    let Some((sql, uri, member)) = model_writer(dir.path(), &hub).await? else {
        return Ok(());
    };
    let response = signed_json(&sql.state, &member, "POST", &uri, &body).await?;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    Ok(())
}

#[tokio::test]
async fn a_model_member_joins_no_runtime_entry() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let hub = model_hub().await?;
    let Some((sql, uri, member)) = model_writer(dir.path(), &hub).await? else {
        return Ok(());
    };
    let response = signed_json(
        &sql.state,
        &member,
        "POST",
        &uri,
        &create_body("Fork", "b1"),
    )
    .await?;
    assert_eq!(response.status(), StatusCode::CREATED);
    let response = signed_json(
        &sql.state,
        &member,
        "POST",
        &format!("{uri}/Fork/members"),
        &json!({"model": gguf_model("Public-GGUF"), "quantization": "q4_0"}),
    )
    .await?;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    Ok(())
}

/// The audit actions that the log lists under `org`.
async fn org_actions(
    state: &AppState,
    org: &OrgId,
) -> anyhow::Result<Vec<pipette_plan_types::AuditAction>> {
    Ok(state
        .audit_store
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("audit store"))?
        .list_events(
            &AuditFilter {
                org_id: Some(org.clone()),
                ..Default::default()
            },
            None,
            NonZeroUsize::new(100).unwrap_or(NonZeroUsize::MIN),
        )
        .await?
        .items
        .into_iter()
        .map(|event| event.action)
        .collect())
}

/// The `acme` org with a hand-made runtime entry `Fork`, a hand-made `Held`, a
/// tombstoned `Dead`, a model entry `AcmeLM` with the members
/// `gguf::f16_q4_0` and `gguf::q8_0`, and a tombstoned model entry `DeadLM`.
/// The result is the org's catalog path and a member that holds
/// `edit_catalog`.
async fn renamable_org(state: &AppState) -> anyhow::Result<(OrgId, String, UserSigner)> {
    let store = store_of(state)?;
    let acme = seed_org(state, "acme").await?.org_id;
    let member = registered_user(state, &[UserPermission::EditCatalog]).await?;
    set_user_org(state, &member.1, Some(acme.clone())).await?;
    let scope = CatalogScope::Org(acme.clone());
    let gguf = a_model_member("gguf_text", "AcmeLM-GGUF", "f16_q4_0")?;
    let mut model = a_descriptor_entry("AcmeLM", Kind::HandMade, 300, gguf.clone())?;
    model.members = NonEmptyVec::try_new(vec![
        gguf.clone(),
        a_model_member("gguf_text", "AcmeLM-Q8-GGUF", "q8_0")?,
    ])?;
    let entries = [
        a_descriptor_entry("Fork", Kind::HandMade, 200, a_member("b1", "macos-arm64")?)?,
        a_descriptor_entry("Held", Kind::HandMade, 190, a_member("b1", "macos-arm64")?)?,
        a_descriptor_entry(
            "Vulkn",
            Kind::HandMade,
            185,
            a_member("b1", "linux-x64-vulkan")?,
        )?,
        a_descriptor_entry(
            "Rebuilt",
            Kind::HandMade,
            185,
            a_member("b2", "linux-x64-cuda")?,
        )?,
        a_descriptor_entry("Dead", Kind::HandMade, 180, a_member("b1", "macos-arm64")?)?,
        model,
        a_descriptor_entry("DeadLM", Kind::HandMade, 170, gguf)?,
    ];
    for mut entry in entries {
        entry.scope = scope.clone();
        store.create_entry(&entry).await?;
    }
    for name in ["Dead", "DeadLM"] {
        store
            .set_state(&scope, &CatalogName::try_new(name)?, EntryState::Tombstoned)
            .await?;
    }
    let base = format!("/api/v1/orgs/{acme}/descriptor-catalog");
    Ok((acme, base, member))
}

#[rstest]
#[case::renamed("Fork", json!({"name": "Spoon"}), StatusCode::OK)]
#[case::case_only("Fork", json!({"name": "FORK"}), StatusCode::OK)]
#[case::bad_name("Fork", json!({"name": "-Spoon"}), StatusCode::BAD_REQUEST)]
#[case::unknown_field("Fork", json!({"name": "Spoon", "scope": "global"}), StatusCode::BAD_REQUEST)]
#[case::missing("Missing", json!({"name": "Spoon"}), StatusCode::NOT_FOUND)]
#[case::tombstoned("Dead", json!({"name": "Spoon"}), StatusCode::CONFLICT)]
#[case::same_name("Fork", json!({"name": "Fork"}), StatusCode::CONFLICT)]
#[case::other_build("Fork", json!({"name": "rebuilt"}), StatusCode::BAD_REQUEST)]
#[case::runtime_into_model("Fork", json!({"name": "AcmeLM"}), StatusCode::BAD_REQUEST)]
#[case::tombstoned_holder("Fork", json!({"name": "DEAD"}), StatusCode::CONFLICT)]
#[tokio::test]
async fn an_org_entry_rename_answers(
    #[case] name: &str,
    #[case] body: Value,
    #[case] status: StatusCode,
) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let (acme, base, member) = renamable_org(state).await?;
    let response = signed_json(
        state,
        &member,
        "POST",
        &format!("{base}/{name}/rename"),
        &body,
    )
    .await?;
    assert_eq!(response.status(), status);
    if status == StatusCode::OK {
        super::api_schema::assert_conforms("RenameDescriptorEntryRequest", &body)?;
        let entry = body_json(response).await?;
        assert_eq!(entry["name"], body["name"], "{entry}");
        let renamed = store_of(state)?
            .get_entry(&CatalogScope::Org(acme), &CatalogName::try_new(name)?)
            .await?
            .map(|entry| entry.name.to_string());
        let new_name = body["name"].as_str().unwrap_or_default();
        let expected = name
            .eq_ignore_ascii_case(new_name)
            .then(|| new_name.to_owned());
        assert_eq!(
            renamed, expected,
            "the old name resolves only for a case-only rename"
        );
    }
    Ok(())
}

#[rstest]
#[case::new_flavor("Vulkn", "fork", &["macos-arm64", "linux-x64-vulkan"], &["linux-x64-vulkan"], &[])]
#[case::identical_member("Held", "FORK", &["macos-arm64"], &[], &["macos-arm64"])]
#[tokio::test]
async fn an_org_rename_to_a_live_name_merges_and_is_audited(
    #[case] name: &str,
    #[case] new_name: &str,
    #[case] flavors: &[&str],
    #[case] moved: &[&str],
    #[case] skipped: &[&str],
) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let (acme, base, member) = renamable_org(state).await?;
    let scope = CatalogScope::Org(acme.clone());
    let body = json!({ "name": new_name });
    let response = signed_json(
        state,
        &member,
        "POST",
        &format!("{base}/{name}/rename"),
        &body,
    )
    .await?;
    assert_eq!(response.status(), StatusCode::OK);
    let entry = body_json(response).await?;
    assert_eq!(entry["name"], "Fork", "{entry}");
    let selectors: Vec<&str> = entry["members"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|member| member["selector"].as_str())
        .collect();
    let expected: Vec<String> = flavors
        .iter()
        .map(|flavor| format!("Fork::{flavor}"))
        .collect();
    assert_eq!(selectors, expected, "{entry}");
    let store = store_of(state)?;
    assert!(
        store
            .get_entry(&scope, &CatalogName::try_new(name)?)
            .await?
            .is_none(),
        "the merge must delete {name}"
    );

    let page = state
        .audit_store
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("audit store"))?
        .list_events(
            &AuditFilter {
                org_id: Some(acme),
                ..Default::default()
            },
            None,
            NonZeroUsize::new(100).unwrap_or(NonZeroUsize::MIN),
        )
        .await?;
    let merges: Vec<_> = page
        .items
        .iter()
        .filter(|event| {
            matches!(
                event.action,
                pipette_plan_types::AuditAction::CatalogMerge { .. }
            )
        })
        .map(|event| event.action.clone())
        .collect();
    let owned = |keys: &[&str]| keys.iter().map(|key| (*key).to_owned()).collect::<Vec<_>>();
    assert_eq!(
        merges,
        [pipette_plan_types::AuditAction::CatalogMerge {
            scope,
            old_name: CatalogName::try_new(name)?,
            into_name: CatalogName::try_new("Fork")?,
            moved: owned(moved),
            skipped: owned(skipped),
        }]
    );
    Ok(())
}

#[rstest]
#[case::relabeled("AcmeLM", json!({"format": "gguf", "from": "f16_q4_0", "to": "q4_0"}), StatusCode::OK)]
#[case::bad_label("AcmeLM", json!({"format": "gguf", "from": "f16_q4_0", "to": "Q4_0"}), StatusCode::BAD_REQUEST)]
#[case::bad_format("AcmeLM", json!({"format": "onnx2", "from": "f16_q4_0", "to": "q4_0"}), StatusCode::BAD_REQUEST)]
#[case::runtime_entry("Fork", json!({"format": "gguf", "from": "f16_q4_0", "to": "q4_0"}), StatusCode::BAD_REQUEST)]
#[case::missing("Missing", json!({"format": "gguf", "from": "f16_q4_0", "to": "q4_0"}), StatusCode::NOT_FOUND)]
#[case::no_member("AcmeLM", json!({"format": "gguf", "from": "q2_k", "to": "q4_0"}), StatusCode::NOT_FOUND)]
#[case::tombstoned("DeadLM", json!({"format": "gguf", "from": "f16_q4_0", "to": "q4_0"}), StatusCode::CONFLICT)]
#[case::same_label("AcmeLM", json!({"format": "gguf", "from": "f16_q4_0", "to": "f16_q4_0"}), StatusCode::CONFLICT)]
#[case::taken("AcmeLM", json!({"format": "gguf", "from": "f16_q4_0", "to": "q8_0"}), StatusCode::CONFLICT)]
#[tokio::test]
async fn an_org_member_relabel_answers(
    #[case] name: &str,
    #[case] body: Value,
    #[case] status: StatusCode,
) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let (_, base, member) = renamable_org(state).await?;
    let uri = format!("{base}/{name}/members/relabel");
    let response = signed_json(state, &member, "POST", &uri, &body).await?;
    assert_eq!(response.status(), status);
    if status == StatusCode::OK {
        super::api_schema::assert_conforms("RelabelDescriptorMemberRequest", &body)?;
        let entry = body_json(response).await?;
        let selectors: Vec<&str> = entry["members"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|member| member["selector"].as_str())
            .collect();
        assert_eq!(
            selectors,
            ["AcmeLM::gguf::q4_0", "AcmeLM::gguf::q8_0"],
            "{entry}"
        );
    }
    Ok(())
}

#[rstest]
#[case::set("AcmeLM", json!({"family": "Acme"}), StatusCode::OK, Some("Acme"))]
#[case::default("AcmeLM", json!({"family": null}), StatusCode::OK, None)]
#[case::omitted_family("AcmeLM", json!({}), StatusCode::OK, Some("Previous"))]
#[case::bad_family("AcmeLM", json!({"family": "-Acme"}), StatusCode::BAD_REQUEST, None)]
#[case::unknown_field("AcmeLM", json!({"family": "Acme", "name": "x"}), StatusCode::BAD_REQUEST, None)]
#[case::runtime_entry("Fork", json!({"family": "Acme"}), StatusCode::BAD_REQUEST, None)]
#[case::missing("Missing", json!({"family": "Acme"}), StatusCode::NOT_FOUND, None)]
#[case::tombstoned("DeadLM", json!({"family": "Acme"}), StatusCode::CONFLICT, None)]
#[tokio::test]
async fn an_org_family_change_answers(
    #[case] name: &str,
    #[case] body: Value,
    #[case] status: StatusCode,
    #[case] family: Option<&str>,
) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let (acme, base, member) = renamable_org(state).await?;
    let uri = format!("{base}/{name}/family");
    let scope = CatalogScope::Org(acme.clone());
    let name = CatalogName::try_new(name)?;
    let store = store_of(state)?;
    let previous = CatalogName::try_new("Previous")?;
    if body["family"].is_null() {
        let outcome = store
            .set_family(&scope, &name, Some(&previous), None)
            .await?;
        assert!(matches!(outcome, pipette_store::SetFamilyOutcome::Set(_)));
    }
    let reader = registered_user(state, &[]).await?;
    set_user_org(state, &reader.1, Some(acme.clone())).await?;
    let refused = signed_json(state, &reader, "POST", &uri, &body).await?;
    assert_eq!(refused.status(), StatusCode::FORBIDDEN);

    let response = signed_json(state, &member, "POST", &uri, &body).await?;
    assert_eq!(response.status(), status);
    let changes: Vec<_> = org_actions(state, &acme)
        .await?
        .into_iter()
        .filter(|action| {
            matches!(
                action,
                pipette_plan_types::AuditAction::CatalogSetFamily { .. }
            )
        })
        .collect();
    if status != StatusCode::OK {
        assert!(changes.is_empty(), "{changes:?}");
        return Ok(());
    }
    super::api_schema::assert_conforms("SetDescriptorEntryFamilyRequest", &body)?;
    let entry = body_json(response).await?;
    assert_eq!(entry["family"], family.unwrap_or("AcmeLM"), "{entry}");
    if body.get("family").is_none() {
        assert!(changes.is_empty(), "{changes:?}");
        let stored = store
            .get_entry(&scope, &name)
            .await?
            .context("the model entry")?;
        assert_eq!(stored.family, Some(previous));
        return Ok(());
    }
    assert_eq!(
        changes,
        [pipette_plan_types::AuditAction::CatalogSetFamily {
            scope,
            name,
            family: family.map(CatalogName::try_new).transpose()?,
        }]
    );
    Ok(())
}

#[rstest]
#[case::set("AcmeLM", json!({"logo_uri": "https://pipette.liquid.ai/logos/acme.svg"}), StatusCode::OK, false)]
#[case::other_case("acmelm", json!({"logo_uri": "https://pipette.liquid.ai/logos/acme.svg"}), StatusCode::OK, false)]
#[case::data("AcmeLM", json!({"logo_uri": "data:image/svg+xml;base64,PHN2Zy8+"}), StatusCode::OK, false)]
#[case::max_embedded("AcmeLM", {
    let prefix = "data:image/webp;base64,";
    let room = LogoUri::MAX_LEN - prefix.len();
    json!({"logo_uri": format!("{prefix}{}", "a".repeat(room - room % 4))})
}, StatusCode::OK, false)]
#[case::max_hosted("AcmeLM", json!({"logo_uri": format!("{}{}", LogoUri::PREFIX, "a".repeat(LogoUri::MAX_LEN - LogoUri::PREFIX.len()))}), StatusCode::OK, false)]
#[case::body_too_large("AcmeLM", json!({"logo_uri": "a".repeat(65 * 1024)}), StatusCode::PAYLOAD_TOO_LARGE, false)]
#[case::data_jpeg("AcmeLM", json!({"logo_uri": "data:image/jpeg;base64,PHN2Zy8+"}), StatusCode::BAD_REQUEST, false)]
#[case::removed("AcmeLM", json!({"logo_uri": null}), StatusCode::OK, true)]
#[case::removed_unknown("Missing", json!({"logo_uri": null}), StatusCode::OK, false)]
#[case::omitted("AcmeLM", json!({}), StatusCode::BAD_REQUEST, false)]
#[case::unknown_field("AcmeLM", json!({"logo_uri": null, "scope": "global"}), StatusCode::BAD_REQUEST, false)]
#[case::other_host("AcmeLM", json!({"logo_uri": "https://example.com/logos/acme.svg"}), StatusCode::BAD_REQUEST, false)]
#[case::parent_dir("AcmeLM", json!({"logo_uri": "https://pipette.liquid.ai/logos/../acme.svg"}), StatusCode::BAD_REQUEST, false)]
#[case::runtime_family("Fork", json!({"logo_uri": "https://pipette.liquid.ai/logos/fork.svg"}), StatusCode::NOT_FOUND, false)]
#[case::tombstoned("DeadLM", json!({"logo_uri": "https://pipette.liquid.ai/logos/dead.svg"}), StatusCode::NOT_FOUND, false)]
#[case::missing("Missing", json!({"logo_uri": "https://pipette.liquid.ai/logos/x.svg"}), StatusCode::NOT_FOUND, false)]
#[tokio::test]
async fn an_org_family_logo_change_answers(
    #[case] family: &str,
    #[case] body: Value,
    #[case] status: StatusCode,
    #[case] preset: bool,
) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let (acme, _, member) = renamable_org(state).await?;
    let uri = format!("/api/v1/orgs/{acme}/descriptor-families/{family}/logo");
    let scope = CatalogScope::Org(acme.clone());
    let store = store_of(state)?;
    let family = CatalogName::try_new(family)?;
    if preset {
        let previous = LogoUri::try_new(format!("{}previous.svg", LogoUri::PREFIX))?;
        store
            .set_family_logo(&scope, &family, Some(&previous), None)
            .await?;
    }
    let reader = registered_user(state, &[]).await?;
    set_user_org(state, &reader.1, Some(acme.clone())).await?;
    let refused = signed_json(state, &reader, "POST", &uri, &body).await?;
    assert_eq!(refused.status(), StatusCode::FORBIDDEN);

    let response = signed_json(state, &member, "POST", &uri, &body).await?;
    assert_eq!(response.status(), status);
    let changes: Vec<_> = org_actions(state, &acme)
        .await?
        .into_iter()
        .filter(|action| {
            matches!(
                action,
                pipette_plan_types::AuditAction::CatalogSetFamilyLogo { .. }
            )
        })
        .collect();
    if status != StatusCode::OK {
        assert!(changes.is_empty(), "{changes:?}");
        return Ok(());
    }
    super::api_schema::assert_conforms("SetDescriptorFamilyLogoRequest", &body)?;
    let answer = body_json(response).await?;
    super::api_schema::assert_conforms("DescriptorFamilyLogoView", &answer)?;
    let logo_uri = body["logo_uri"]
        .as_str()
        .map(LogoUri::try_new)
        .transpose()?;
    assert_eq!(
        answer,
        json!({"scope": acme.as_str(), "family": family.as_str(), "logo_uri": body["logo_uri"]})
    );
    let stored: Vec<_> = store
        .family_logos(std::slice::from_ref(&scope))
        .await?
        .into_iter()
        .map(|logo| logo.sha256.to_string())
        .collect();
    assert_eq!(
        stored,
        Vec::from_iter(logo_uri.as_ref().map(LogoUri::sha256))
    );
    // A removal that found no logo changed nothing, so it records nothing.
    let removed_nothing = logo_uri.is_none() && !preset;
    let expected =
        (!removed_nothing).then_some(pipette_plan_types::AuditAction::CatalogSetFamilyLogo {
            scope,
            family,
            logo_uri,
        });
    assert_eq!(changes, Vec::from_iter(expected));
    Ok(())
}

/// An entry reads the logo digest of its family from its own scope, or else
/// the global logo of the family. A reader fetches a logo by its digest from
/// a scope that it can read.
#[tokio::test]
async fn a_family_logo_reads_from_the_entry_scope_then_global() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let store = store_of(state)?;
    let acme = seed_org(state, "acme").await?.org_id;
    let org = CatalogScope::Org(acme.clone());
    let mut entries = [
        a_model_entry_of("AcmeLM-3B", 50, &[("mlx", "AcmeLM-3B-MLX", "4bit")])?,
        a_model_entry_of("AcmeLM-7B", 40, &[("mlx", "AcmeLM-7B-MLX", "4bit")])?,
        a_model_entry_of("Other-1B", 30, &[("mlx", "Other-1B-MLX", "4bit")])?,
    ];
    entries[1].scope = org.clone();
    entries[2].scope = org.clone();
    for entry in &entries {
        store.create_entry(entry).await?;
    }
    let logo = |file: &str| LogoUri::try_new(format!("{}{file}", LogoUri::PREFIX));
    let set = |scope: &CatalogScope, family: &str, file: &str| {
        let scope = scope.clone();
        let family = family.to_owned();
        let file = file.to_owned();
        async move {
            let outcome = store
                .set_family_logo(
                    &scope,
                    &CatalogName::try_new(family)?,
                    Some(&logo(&file)?),
                    None,
                )
                .await?;
            anyhow::ensure!(
                matches!(outcome, pipette_store::SetFamilyLogoOutcome::Set(_)),
                "{outcome:?}"
            );
            anyhow::Ok(())
        }
    };
    set(&CatalogScope::Global, "acmelm", "global.svg").await?;
    set(&org, "Other", "other.svg").await?;
    let signer = registered_user(state, &[]).await?;
    set_user_org(state, &signer.1, Some(acme.clone())).await?;
    let logos = || async {
        let (status, page) = read(state, &signer, BASE).await?;
        anyhow::ensure!(status == StatusCode::OK, "{page}");
        crate::api_schema::assert_conforms("DescriptorEntryListRow", &page["items"][0])?;
        Ok(page["items"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|row| (row["name"].clone(), row["family_logo_sha256"].clone()))
            .collect::<HashMap<_, _>>())
    };
    let uri = |file: &str| -> anyhow::Result<Value> { Ok(json!(logo(file)?.sha256())) };
    assert_eq!(
        logos().await?,
        HashMap::from([
            (json!("AcmeLM-3B"), uri("global.svg")?),
            (json!("AcmeLM-7B"), uri("global.svg")?),
            (json!("Other-1B"), uri("other.svg")?),
        ])
    );

    set(&org, "AcmeLM", "acme.svg").await?;
    assert_eq!(
        logos().await?,
        HashMap::from([
            (json!("AcmeLM-3B"), uri("global.svg")?),
            (json!("AcmeLM-7B"), uri("acme.svg")?),
            (json!("Other-1B"), uri("other.svg")?),
        ])
    );

    // A user outside acme fetches the global logo, but not the acme logo.
    let outsider = registered_user(state, &[]).await?;
    for (signer, file, expected) in [
        (&signer, "acme.svg", StatusCode::OK),
        (&signer, "global.svg", StatusCode::OK),
        (&outsider, "global.svg", StatusCode::OK),
        (&outsider, "acme.svg", StatusCode::NOT_FOUND),
        (&signer, "unknown.svg", StatusCode::NOT_FOUND),
    ] {
        let path = format!("{BASE}/family-logos/{}", logo(file)?.sha256());
        let response = signed_empty(state, signer, "GET", &path).await?;
        let status = response.status();
        assert_eq!(
            response
                .headers()
                .get(header::CACHE_CONTROL)
                .and_then(|value| value.to_str().ok()),
            Some("private, no-store")
        );
        let body = body_json(response).await?;
        assert_eq!(status, expected, "{file}: {body}");
        if status == StatusCode::OK {
            crate::api_schema::assert_conforms("DescriptorFamilyLogo", &body)?;
            assert_eq!(body["logo_uri"], logo(file)?.as_str(), "{file}");
        }
    }
    let (status, body) = read(state, &signer, &format!("{BASE}/family-logos/ABC")).await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    Ok(())
}

#[rstest]
#[case::removed("AcmeLM", json!({"member": "gguf::q8_0"}), StatusCode::OK)]
#[case::model_key_shape("AcmeLM", json!({"member": "q8_0"}), StatusCode::BAD_REQUEST)]
#[case::unknown_field("AcmeLM", json!({"member": "gguf::q8_0", "scope": "global"}), StatusCode::BAD_REQUEST)]
#[case::missing("Missing", json!({"member": "gguf::q8_0"}), StatusCode::NOT_FOUND)]
#[case::no_member("AcmeLM", json!({"member": "gguf::q2_k"}), StatusCode::NOT_FOUND)]
#[case::tombstoned("DeadLM", json!({"member": "gguf::f16_q4_0"}), StatusCode::CONFLICT)]
#[case::last_member("Fork", json!({"member": "macos-arm64"}), StatusCode::CONFLICT)]
#[tokio::test]
async fn an_org_member_removal_answers(
    #[case] name: &str,
    #[case] body: Value,
    #[case] status: StatusCode,
) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let (acme, base, member) = renamable_org(state).await?;
    let uri = format!("{base}/{name}/members/remove");
    let reader = registered_user(state, &[]).await?;
    set_user_org(state, &reader.1, Some(acme.clone())).await?;
    let refused = signed_json(state, &reader, "POST", &uri, &body).await?;
    assert_eq!(refused.status(), StatusCode::FORBIDDEN);

    let response = signed_json(state, &member, "POST", &uri, &body).await?;
    assert_eq!(response.status(), status);
    let removals: Vec<_> = state
        .audit_store
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("audit store"))?
        .list_events(
            &AuditFilter {
                org_id: Some(acme.clone()),
                ..Default::default()
            },
            None,
            NonZeroUsize::new(100).unwrap_or(NonZeroUsize::MIN),
        )
        .await?
        .items
        .into_iter()
        .filter_map(|event| match event.action {
            pipette_plan_types::AuditAction::CatalogRemoveMember { member, .. } => Some(member),
            pipette_plan_types::AuditAction::Http { .. }
            | pipette_plan_types::AuditAction::CatalogSetFamily { .. }
            | pipette_plan_types::AuditAction::CatalogSetFamilyLogo { .. }
            | pipette_plan_types::AuditAction::Cli { .. }
            | pipette_plan_types::AuditAction::CatalogRename { .. }
            | pipette_plan_types::AuditAction::CatalogMerge { .. }
            | pipette_plan_types::AuditAction::CatalogMoveToGlobal { .. }
            | pipette_plan_types::AuditAction::FirstClerkSignIn { .. }
            | pipette_plan_types::AuditAction::GroupPolicy { .. }
            | pipette_plan_types::AuditAction::SessionRequested { .. }
            | pipette_plan_types::AuditAction::SessionStarted { .. }
            | pipette_plan_types::AuditAction::SessionEnded { .. } => None,
        })
        .collect();
    if status != StatusCode::OK {
        assert!(removals.is_empty(), "{removals:?}");
        return Ok(());
    }
    super::api_schema::assert_conforms("RemoveDescriptorMemberRequest", &body)?;
    let entry = body_json(response).await?;
    let selectors: Vec<&str> = entry["members"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|member| member["selector"].as_str())
        .collect();
    assert_eq!(selectors, ["AcmeLM::gguf::f16_q4_0"], "{entry}");
    assert_eq!(removals, ["gguf::q8_0"]);
    Ok(())
}

#[rstest]
#[case::outside_editor(UserPermission::EditCatalog, StatusCode::NOT_FOUND, 2)]
#[case::outside_administrator(UserPermission::EditAnyCatalog, StatusCode::OK, 1)]
#[tokio::test]
async fn an_outside_users_member_removal_respects_catalog_permissions(
    #[case] permission: UserPermission,
    #[case] status: StatusCode,
    #[case] remaining: usize,
) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let (acme, base, _) = renamable_org(state).await?;
    let beta = seed_org(state, "beta").await?.org_id;
    let outsider = registered_user(state, &[permission]).await?;
    set_user_org(state, &outsider.1, Some(beta)).await?;

    let response = signed_json(
        state,
        &outsider,
        "POST",
        &format!("{base}/AcmeLM/members/remove"),
        &json!({"member": "gguf::q8_0"}),
    )
    .await?;
    assert_eq!(response.status(), status);
    let entry = store_of(state)?
        .get_entry(&CatalogScope::Org(acme), &CatalogName::try_new("AcmeLM")?)
        .await?
        .context("AcmeLM entry")?;
    assert_eq!(entry.members.len(), remaining);
    if status == StatusCode::OK {
        let updated = body_json(response).await?;
        assert_eq!(
            updated["members"][0]["selector"],
            "acme/AcmeLM::gguf::f16_q4_0"
        );
        assert_eq!(updated["members"].as_array().map(Vec::len), Some(1));
    }
    Ok(())
}

#[tokio::test]
async fn org_renames_and_relabels_are_gated_unshadow_and_are_audited() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let (acme, base, member) = renamable_org(state).await?;
    let reader = registered_user(state, &[]).await?;
    set_user_org(state, &reader.1, Some(acme.clone())).await?;
    let rename = json!({"name": "Spoon"});
    let relabel = json!({"format": "gguf", "from": "f16_q4_0", "to": "q4_0"});
    let writes = [
        (format!("{base}/fork/rename"), &rename),
        (format!("{base}/AcmeLM/members/relabel"), &relabel),
    ];
    for (uri, body) in &writes {
        let response = signed_json(state, &reader, "POST", uri, body).await?;
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{uri}");
    }

    store_of(state)?
        .create_entry(&a_descriptor_entry(
            "Fork",
            Kind::HandMade,
            100,
            a_member("b2", "macos-arm64")?,
        )?)
        .await?;
    let lookup = format!("{BASE}/names?names=Fork");
    let (status, named) = read(state, &reader, &lookup).await?;
    assert_eq!(status, StatusCode::OK, "{named}");
    assert_eq!(
        named["entries"][0]["scope"],
        json!(acme.as_str()),
        "{named}"
    );
    for (uri, body) in &writes {
        let response = signed_json(state, &member, "POST", uri, body).await?;
        assert_eq!(response.status(), StatusCode::OK, "{uri}");
    }
    let (status, named) = read(state, &reader, &lookup).await?;
    assert_eq!(status, StatusCode::OK, "{named}");
    assert_eq!(named["entries"][0]["scope"], "global", "{named}");

    let audit = state
        .audit_store
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("audit store"))?;
    let page = audit
        .list_events(
            &AuditFilter {
                org_id: Some(acme.clone()),
                ..Default::default()
            },
            None,
            NonZeroUsize::new(100).unwrap_or(NonZeroUsize::MIN),
        )
        .await?;
    let audited: Vec<(String, u16)> = page
        .items
        .iter()
        .filter_map(|event| {
            if let pipette_plan_types::AuditAction::Http { route, status, .. } = &event.action
                && (route.ends_with("/rename") || route.ends_with("/relabel"))
            {
                Some((route.clone(), *status))
            } else {
                None
            }
        })
        .collect();
    for suffix in ["/rename", "/members/relabel"] {
        for status in [200, 403] {
            assert!(
                audited
                    .iter()
                    .any(|(route, got)| route.ends_with(suffix) && *got == status),
                "{suffix} {status}: {audited:?}"
            );
        }
    }
    let renames: Vec<_> = page
        .items
        .iter()
        .filter_map(|event| match &event.action {
            pipette_plan_types::AuditAction::CatalogRename {
                scope,
                old_name,
                new_name,
            } => Some((scope, old_name, new_name)),
            pipette_plan_types::AuditAction::Http { .. }
            | pipette_plan_types::AuditAction::Cli { .. }
            | pipette_plan_types::AuditAction::CatalogMerge { .. }
            | pipette_plan_types::AuditAction::CatalogRemoveMember { .. }
            | pipette_plan_types::AuditAction::CatalogSetFamily { .. }
            | pipette_plan_types::AuditAction::CatalogSetFamilyLogo { .. }
            | pipette_plan_types::AuditAction::CatalogMoveToGlobal { .. }
            | pipette_plan_types::AuditAction::FirstClerkSignIn { .. }
            | pipette_plan_types::AuditAction::GroupPolicy { .. }
            | pipette_plan_types::AuditAction::SessionRequested { .. }
            | pipette_plan_types::AuditAction::SessionStarted { .. }
            | pipette_plan_types::AuditAction::SessionEnded { .. } => None,
        })
        .collect();
    assert_eq!(renames.len(), 1, "{renames:?}");
    assert_eq!(renames[0].0, &CatalogScope::Org(acme));
    assert_eq!(renames[0].1, &CatalogName::try_new("Fork")?);
    assert_eq!(renames[0].2, &CatalogName::try_new("Spoon")?);
    Ok(())
}

/// The bytes inside an array of a document from `submittable_document`,
/// where a test writes a catalog name or selector.
fn array_span(document: &str, marker: &str) -> anyhow::Result<std::ops::Range<usize>> {
    let start = document
        .find(marker)
        .with_context(|| format!("find array starting with {marker:?}"))?
        + marker.len();
    let len = document
        .get(start..)
        .with_context(|| format!("read array starting with {marker:?}"))?
        .find(']')
        .with_context(|| format!("find end of array starting with {marker:?}"))?;
    Ok(start..start + len)
}

#[tokio::test]
async fn plan_names_are_stored_and_returned_without_resolving_again() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let store = store_of(state)?;
    store
        .create_entry(&a_descriptor_entry(
            "example",
            Kind::HandMade,
            100,
            a_member("b5000", "macos-arm64")?,
        )?)
        .await?;
    let signer = registered_user(
        state,
        &[
            UserPermission::SubmitPlans,
            UserPermission::ReadPlans,
            UserPermission::ReadClients,
            UserPermission::CancelPlans,
        ],
    )
    .await?;
    let (_, client) = register_and_approve(state).await?;
    let twin = submittable_document(&client, "named", 1);
    let runtimes = array_span(&twin, "runtimes = [")?;
    let mut text = twin.clone();
    text.replace_range(runtimes, "\"global/example::macos-arm64\"");
    let dry = post_plan_document(
        state,
        &signer,
        "/api/v1/campaigns?name=Names&dry_run=true",
        &text,
    )
    .await?;
    assert_eq!(dry.status(), StatusCode::OK);
    let dry = body_json(dry).await?;
    let document = json_str(&dry, "document")?;
    assert!(document.contains("# catalog name at filing: global/example::macos-arm64"));
    let twin_dry = body_json(
        post_plan_document(
            state,
            &signer,
            "/api/v1/campaigns?name=Twin&dry_run=true",
            &twin,
        )
        .await?,
    )
    .await?;
    assert_eq!(dry["bodies"], twin_dry["bodies"]);
    assert_nothing_staged(state).await?;
    let filed = post_plan_document(state, &signer, "/api/v1/campaigns?name=Names", &text).await?;
    assert_eq!(filed.status(), StatusCode::CREATED);
    let filed = body_json(filed).await?;
    let plan = &filed["plan"];
    assert_eq!(plan["document"], document);
    let id = pipette_plan_types::PlanId::try_new(json_str(plan, "plan_id")?)?;
    let stored = state
        .plan_store
        .get_plan_source(&id)
        .await?
        .context("stored document")?;
    assert_eq!(stored.text(), document);
    let manifest = state
        .plan_store
        .get_plan(&id)
        .await?
        .context("filed manifest")?;
    assert_eq!(
        manifest.submitted_sha256.as_ref(),
        Some(pipette_core::plan::PlanSource::new(text.clone())?.sha256())
    );
    let bare = text.replace("global/example::macos-arm64", "example");
    for offered in [false, true] {
        let mut test_state = state.clone();
        let mut config = (*state.config).clone();
        if offered {
            config.descriptor_catalog.offer_rules.push(OfferRule {
                runtime_type: pipette_plan_types::RuntimeType::LlamacppCliStockTools,
                flavor: Some("macos-arm64".into()),
                requires: ["os:linux".into()].into(),
                any_of: Vec::new(),
            });
        }
        test_state.config = std::sync::Arc::new(config);
        let document = bare.replace(
            &format!("clients  = [\"{client}\"]"),
            "requires = ['os:macos']",
        );
        let refusal = post_plan_document(
            &test_state,
            &signer,
            "/api/v1/campaigns?name=Ambiguous",
            &document,
        )
        .await?;
        assert_eq!(refusal.status(), StatusCode::BAD_REQUEST);
        let verdict = body_json(
            post_plan_document(&test_state, &signer, "/api/v1/plans/validate", &document).await?,
        )
        .await?;
        assert_eq!(verdict["issues"][0]["severity"], "error");
        let message = json_str(&verdict["issues"][0], "message")?;
        assert!(
            message.contains(if offered {
                "excludes some devices"
            } else {
                "offers no member"
            }),
            "{message}"
        );
    }
    // A bare name cannot establish its offer for a client the roster does not
    // hold. An explicit member still files with the planner's fleet warning.
    let tag = pipette_plan_types::Tag::try_new("catalog-test")?;
    state.tag_store.add_client_tag(&client, &tag).await?;
    let mut open_state = state.clone();
    let mut config = (*state.config).clone();
    config.descriptor_catalog.offer_rules.push(OfferRule {
        runtime_type: pipette_plan_types::RuntimeType::LlamacppCliStockTools,
        flavor: Some("macos-arm64".into()),
        requires: [pipette_core::client::tag_flag(&tag)].into(),
        any_of: Vec::new(),
    });
    open_state.config = std::sync::Arc::new(config);
    let unknown = bare.replace(
        &format!("clients  = [\"{client}\"]"),
        &format!("clients  = [\"{client}\", \"ev1_nobody\"]"),
    );
    let refused_unknown = post_plan_document(
        &open_state,
        &signer,
        "/api/v1/campaigns?name=UnknownBare",
        &unknown,
    )
    .await?;
    assert_eq!(refused_unknown.status(), StatusCode::BAD_REQUEST);
    let explicit_unknown = text.replace(
        &format!("clients  = [\"{client}\"]"),
        &format!("clients  = [\"{client}\", \"ev1_nobody\"]"),
    );
    let filed_unknown = post_plan_document(
        &open_state,
        &signer,
        "/api/v1/campaigns?name=Unknown",
        &explicit_unknown,
    )
    .await?;
    let status = filed_unknown.status();
    let filed_unknown = body_json(filed_unknown).await?;
    assert_eq!(status, StatusCode::CREATED, "{filed_unknown}");
    assert!(
        filed_unknown.to_string().contains("ev1_nobody"),
        "{filed_unknown}"
    );
    let campaign_id = json_str(&filed, "campaign_id")?;
    let edit = text
        .get(text.find("[[variants]]").context("variant block")?..)
        .context("variant slice")?;
    let edit_uri =
        format!("/api/v1/campaigns/{campaign_id}/variants?base_plan_id={id}&dry_run=true");
    let edited = post_plan_document(state, &signer, &edit_uri, edit).await?;
    assert_eq!(edited.status(), StatusCode::OK);
    let edited = body_json(edited).await?;
    assert!(
        json_str(&edited, "document")?
            .contains("# catalog name at filing: global/example::macos-arm64")
    );
    store
        .set_state(
            &CatalogScope::Global,
            &CatalogName::try_new("example")?,
            EntryState::Hidden,
        )
        .await?;
    let hidden =
        body_json(post_plan_document(state, &signer, "/api/v1/plans/validate", &text).await?)
            .await?;
    assert!(
        hidden["issues"]
            .as_array()
            .context("issues")?
            .iter()
            .any(|i| i["severity"] == "warning"
                && i["line"].is_number()
                && i["message"].as_str().is_some_and(|m| m.contains("hidden")))
    );
    let filed_hidden =
        post_plan_document(state, &signer, "/api/v1/campaigns?name=Hidden", &text).await?;
    let status = filed_hidden.status();
    let filed_hidden = body_json(filed_hidden).await?;
    assert_eq!(status, StatusCode::CREATED, "{filed_hidden}");
    assert!(
        filed_hidden["plan"]["plan_warnings"]
            .as_array()
            .context("plan warnings")?
            .iter()
            .any(|w| w.as_str().is_some_and(|m| m.contains("hidden"))),
        "{filed_hidden}"
    );
    store
        .set_state(
            &CatalogScope::Global,
            &CatalogName::try_new("example")?,
            EntryState::Tombstoned,
        )
        .await?;
    let validate = body_json(
        post_plan_document(state, &signer, "/api/v1/plans/validate", stored.text()).await?,
    )
    .await?;
    assert_eq!(validate["document"], document);
    assert_eq!(validate["job_count"], 1);
    // The original text is the head's own: its dry run and its filing both
    // resolve nothing again, so the tombstone refuses neither.
    let revise = format!("/api/v1/campaigns/{campaign_id}/document?base_plan_id={id}");
    let again = put_plan_document(state, &signer, &format!("{revise}&dry_run=true"), &text).await?;
    assert_eq!(again.status(), StatusCode::OK);
    let again = body_json(again).await?;
    assert_eq!(again["unchanged"], true, "{again}");
    assert_eq!(again["document"], document);
    assert_eq!(again["bodies"], dry["bodies"]);
    let again = put_plan_document(state, &signer, &revise, &text).await?;
    assert_eq!(again.status(), StatusCode::OK);
    assert_eq!(body_json(again).await?["changed"], false);
    for bad in ["global/example::macos-arm64", "global/missing"] {
        let bad_text = text.replace("global/example::macos-arm64", bad);
        let refusal =
            post_plan_document(state, &signer, "/api/v1/campaigns?name=Bad", &bad_text).await?;
        assert_eq!(refusal.status(), StatusCode::BAD_REQUEST);
        let verdict = body_json(
            post_plan_document(state, &signer, "/api/v1/plans/validate", &bad_text).await?,
        )
        .await?;
        assert!(verdict["document"].is_null());
        assert_eq!(verdict["issues"][0]["severity"], "error");
        assert!(verdict["issues"][0]["line"].is_number());
        assert!(verdict["issues"][0]["column"].is_number());
    }
    Ok(())
}

/// The server writes the model table and catalog comment when it files or
/// edits a plan. This test also uses an organization's vault model.
#[tokio::test]
async fn model_selectors_are_stored_as_their_models() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let store = store_of(state)?;
    store
        .create_entry(&a_descriptor_entry(
            "example-model",
            Kind::HandMade,
            100,
            a_model_member("gguf_text", "example-q4", "q4_0")?,
        )?)
        .await?;
    let acme = seed_org(state, "acme").await?.org_id;
    let signer = registered_user(
        state,
        &[
            UserPermission::SubmitPlans,
            UserPermission::ReadPlans,
            UserPermission::ReadClients,
            UserPermission::CancelPlans,
        ],
    )
    .await?;
    set_user_org(state, &signer.1, Some(acme.clone())).await?;
    let vault_model = vault_model_resource(state, &acme, false).await?;
    let now = jiff::Timestamp::now();
    store
        .create_entry(&pipette_plan_types::DescriptorEntry::new(
            CatalogScope::Org(acme.clone()),
            CatalogName::try_new("VaultLM")?,
            Kind::HandMade,
            EntryState::Active,
            now,
            now,
            pipette_plan_types::DescriptorEntryCreator::Operator,
            NonEmptyVec::try_new(vec![pipette_plan_types::DescriptorMember::new_model(
                serde_json::from_value(vault_model)?,
                pipette_plan_types::QuantizationLabel::try_new("q4_0")?,
                now,
            )?])?,
        )?)
        .await?;
    let (_, client) = register_and_approve(state).await?;
    let mut twin = submittable_document(&client, "models", 1);
    let models = array_span(&twin, "models   = [")?;
    twin.replace_range(
        models.clone(),
        "{ type = \"gguf_text\", source = \"huggingface\", org = \"acme\", repo_name = \"example-q4\", \
         revision = \"0123456789abcdef0123456789abcdef01234567\", path = \"model.gguf\" }",
    );
    let mut text = submittable_document(&client, "models", 1);
    text.replace_range(models, "\"example-model::gguf::q4_0\"");

    let dry = body_json(
        post_plan_document(
            state,
            &signer,
            "/api/v1/campaigns?name=Models&dry_run=true",
            &text,
        )
        .await?,
    )
    .await?;
    let document = json_str(&dry, "document")?;
    assert!(
        document.contains("# catalog name at filing: global/example-model::gguf::q4_0"),
        "{document}"
    );
    let twin_dry = body_json(
        post_plan_document(
            state,
            &signer,
            "/api/v1/campaigns?name=Twin&dry_run=true",
            &twin,
        )
        .await?,
    )
    .await?;
    assert_eq!(dry["bodies"], twin_dry["bodies"]);

    let filed = post_plan_document(state, &signer, "/api/v1/campaigns?name=Models", &text).await?;
    assert_eq!(filed.status(), StatusCode::CREATED);
    let filed = body_json(filed).await?;
    assert_eq!(filed["plan"]["document"], document);
    let campaign_id = json_str(&filed, "campaign_id")?;
    let plan_id = json_str(&filed["plan"], "plan_id")?;
    let edit = text
        .get(text.find("[[variants]]").context("variant block")?..)
        .context("variant slice")?;
    let edited = post_plan_document(
        state,
        &signer,
        &format!("/api/v1/campaigns/{campaign_id}/variants?base_plan_id={plan_id}&dry_run=true"),
        edit,
    )
    .await?;
    assert_eq!(edited.status(), StatusCode::OK);
    assert!(
        json_str(&body_json(edited).await?, "document")?
            .contains("# catalog name at filing: global/example-model::gguf::q4_0")
    );

    let vault = text.replace("example-model::gguf::q4_0", "VaultLM::gguf::q4_0");
    let vault_dry = post_plan_document(
        state,
        &signer,
        "/api/v1/campaigns?name=Vault&dry_run=true",
        &vault,
    )
    .await?;
    let status = vault_dry.status();
    let vault_dry = body_json(vault_dry).await?;
    assert_eq!(status, StatusCode::OK, "{vault_dry}");
    let vault_document = json_str(&vault_dry, "document")?;
    assert!(
        vault_document.contains("# catalog name at filing: acme/VaultLM::gguf::q4_0")
            && vault_document.contains("vault_url"),
        "{vault_document}"
    );
    Ok(())
}

#[rstest]
#[case::incompatible_runtime(
    r#"{ type = "apple_foundation" }"#,
    "example-model::gguf::q4_0",
    "model selector `example-model::gguf::q4_0` has no compatible runtime"
)]
#[case::incomplete_selector(
    r#"{ type = "llamacpp_cli_stock_tools", source = "github_release", repository_url = "github.com/ggml-org/llama.cpp", repository_version = "b5000", flavor = "macos-arm64" }"#,
    "example-model::gguf",
    "Available members: gguf::q4_0"
)]
#[tokio::test]
async fn invalid_model_selectors_are_refused(
    #[case] runtime: &str,
    #[case] selector: &str,
    #[case] expected: &str,
) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    store_of(state)?
        .create_entry(&a_descriptor_entry(
            "example-model",
            Kind::HandMade,
            100,
            a_model_member("gguf_text", "example-q4", "q4_0")?,
        )?)
        .await?;
    let signer = registered_user(state, &[UserPermission::SubmitPlans]).await?;
    let text = format!(
        r#"benchmarks = ["eval_test"]

[[variants]]
requires = ["os:macos"]
runtimes = [{runtime}]
models = [
  "{selector}",
]
"#
    );

    let refusal = post_plan_document(state, &signer, "/api/v1/campaigns?name=Bad", &text).await?;
    let status = refusal.status();
    let refusal = body_json(refusal).await?.to_string();
    assert_eq!(status, StatusCode::BAD_REQUEST, "{refusal}");
    assert!(refusal.contains(expected), "{refusal}");

    let verdict =
        body_json(post_plan_document(state, &signer, "/api/v1/plans/validate", &text).await?)
            .await?;
    let issue = &verdict["issues"][0];
    assert_eq!(issue["severity"], "error");
    assert!(json_str(issue, "message")?.contains(expected), "{verdict}");
    assert_eq!(issue["line"], 7, "{verdict}");
    assert_eq!(issue["column"], 3, "{verdict}");
    Ok(())
}

#[tokio::test]
async fn plan_names_use_the_owner_org_and_never_every_org() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let sql = sql_state_or_skip!(dir.path());
    let state = &sql.state;
    let acme = seed_org(state, "acme").await?.org_id;
    let beta = seed_org(state, "beta").await?.org_id;
    let store = store_of(state)?;
    for (scope, version) in [
        (CatalogScope::Global, "b5000"),
        (CatalogScope::Org(acme.clone()), "b6000"),
        (CatalogScope::Org(beta), "b7000"),
    ] {
        let mut entry = a_descriptor_entry(
            "example",
            Kind::HandMade,
            100,
            a_member(version, "macos-arm64")?,
        )?;
        entry.scope = scope;
        store.create_entry(&entry).await?;
    }
    let signer = registered_user(
        state,
        &[
            UserPermission::SubmitPlans,
            UserPermission::SubmitAnyPlans,
            UserPermission::EditAnyCatalog,
        ],
    )
    .await?;
    set_user_org(state, &signer.1, Some(acme)).await?;
    let (_, client) = register_and_approve(state).await?;
    let twin = submittable_document(&client, "scope", 1);
    let runtimes = array_span(&twin, "runtimes = [")?;
    for (name, expected) in [
        ("example", Some("b6000")),
        ("global/example", Some("b5000")),
        ("acme/example", Some("b6000")),
        ("beta/example", None),
    ] {
        let mut text = twin.clone();
        text.replace_range(runtimes.clone(), &format!("\"{name}::macos-arm64\""));
        let verdict =
            body_json(post_plan_document(state, &signer, "/api/v1/plans/validate", &text).await?)
                .await?;
        if let Some(expected) = expected {
            assert!(
                json_str(&verdict, "document")?.contains(expected),
                "{verdict}"
            );
        } else {
            assert!(verdict["document"].is_null(), "{verdict}");
        }
    }
    Ok(())
}
