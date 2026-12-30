use crate::model::protocol::WalIdentityV1;
use serde::Deserialize;
use std::collections::{BTreeMap, HashSet};

#[derive(Deserialize)]
struct Shard {
    databases: Vec<Route>,
}

#[derive(Deserialize)]
struct Route {
    compute: String,
    identity: WalIdentityV1,
}

pub(super) struct Target {
    pub identity: WalIdentityV1,
    pub writer: super::WriteQueue,
}

#[derive(Default)]
pub(super) struct Routes {
    pub local: BTreeMap<(String, String), Target>,
    pub elsewhere: HashSet<(String, String)>,
}

pub(super) fn load(bootstrap: &WalIdentityV1) -> Result<Routes, String> {
    let mut routes = Routes::default();
    let managed = std::env::var_os("GRANATUM_HTTP_CATALOG_DIR").is_some();
    if let Some(dir) = std::env::var_os("GRANATUM_HTTP_ROUTES_DIR") {
        let compute = std::env::var("GRANATUM_COMPUTE_ID").map_err(|e| e.to_string())?;
        for file in std::fs::read_dir(dir).map_err(|e| e.to_string())? {
            let path = file.map_err(|e| e.to_string())?.path();
            if path.extension().is_some_and(|ext| ext == "json") {
                let bytes = std::fs::read(path).map_err(|e| e.to_string())?;
                let shard: Shard = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
                for route in shard.databases {
                    if route.identity.tenant_id == bootstrap.tenant_id
                        && route.identity.db_id == bootstrap.db_id
                        && (route.compute != compute || &route.identity != bootstrap)
                    {
                        return Err("D1 route conflicts with the bootstrap database".into());
                    }
                    if route.compute != compute {
                        if managed {
                            routes
                                .elsewhere
                                .insert((route.identity.tenant_id, route.identity.db_id));
                        }
                        continue;
                    }

                    route.identity.validate()?;
                    let key = (
                        route.identity.tenant_id.clone(),
                        route.identity.db_id.clone(),
                    );
                    if routes
                        .local
                        .insert(
                            key,
                            Target {
                                identity: route.identity,
                                writer: Default::default(),
                            },
                        )
                        .is_some()
                    {
                        return Err("duplicate D1 database route".into());
                    }
                }
            }
        }
    }
    Ok(routes)
}
