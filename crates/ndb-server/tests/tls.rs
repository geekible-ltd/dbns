//! P10-W3 end-to-end: real `ndb-server` processes under TLS 1.3 —
//! HTTPS REST + TLS gRPC against an rcgen CA, then mTLS where the
//! gRPC client-cert CN authenticates as a directory user (§17.4).

use std::net::{IpAddr, Ipv4Addr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose, SanType,
};
use serde_json::json;
use tempfile::TempDir;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Identity};

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct Pki {
    ca_pem: String,
    server_cert: String,
    server_key: String,
    user_cert: String,
    user_key: String,
}

/// One CA signs both the server cert (SAN localhost/127.0.0.1) and the
/// client cert (CN `mtls_user`) — the same one-CA-per-cluster
/// convention `PeerTls` documents.
fn pki() -> Pki {
    let ca_key = KeyPair::generate().unwrap();
    let mut cp = CertificateParams::new(Vec::<String>::new()).unwrap();
    cp.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    cp.key_usages = vec![
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::KeyCertSign,
    ];
    cp.distinguished_name.push(DnType::CommonName, "it-ca");
    let ca = cp.self_signed(&ca_key).unwrap();
    let issuer = Issuer::from_params(&cp, &ca_key);

    let mut sp = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
    sp.subject_alt_names
        .push(SanType::IpAddress(IpAddr::V4(Ipv4Addr::LOCALHOST)));
    sp.distinguished_name
        .push(DnType::CommonName, "ndb-server");
    sp.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    let server_key = KeyPair::generate().unwrap();
    let server = sp.signed_by(&server_key, &issuer).unwrap();

    let mut up = CertificateParams::new(Vec::<String>::new()).unwrap();
    up.distinguished_name
        .push(DnType::CommonName, "mtls_user");
    up.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    let user_key = KeyPair::generate().unwrap();
    let user = up.signed_by(&user_key, &issuer).unwrap();

    Pki {
        ca_pem: ca.pem(),
        server_cert: server.pem(),
        server_key: server_key.serialize_pem(),
        user_cert: user.pem(),
        user_key: user_key.serialize_pem(),
    }
}

struct Node {
    child: Child,
    rest: u16,
    grpc: u16,
    _tmp: TempDir,
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn config_yaml(
    dir: &Path,
    rest: u16,
    grpc: u16,
    metrics: u16,
    auth: bool,
    mtls: bool,
    pki: &Pki,
) -> PathBuf {
    let cert = dir.join("server.crt");
    let key = dir.join("server.key");
    let ca = dir.join("ca.crt");
    std::fs::write(&cert, &pki.server_cert).unwrap();
    std::fs::write(&key, &pki.server_key).unwrap();
    std::fs::write(&ca, &pki.ca_pem).unwrap();
    let ca_line = if mtls {
        format!("  tls_client_ca_path: {}", ca.display())
    } else {
        String::new()
    };
    let path = dir.join("ndb.yaml");
    std::fs::write(
        &path,
        format!(
            r#"version: 1
node:
  id: tls-node
  listen_address: 127.0.0.1
  rest_port: {rest}
  grpc_port: {grpc}
  raft_id: 1
  raft_port: {raft}
cluster:
  name: it
  enabled: false
storage:
  path: {data}
  buffer_pool_size: 128MB
monitoring:
  metrics_port: {metrics}
security:
  authentication_enabled: {auth}
  tls_enabled: true
  encryption_at_rest: false
  tls_cert_path: {cert}
  tls_key_path: {key}
{ca_line}
logging:
  level: warn
  structured: false
"#,
            data = dir.join("data").display(),
            cert = cert.display(),
            key = key.display(),
            raft = free_port(),
        ),
    )
    .unwrap();
    path
}

fn spawn(rest: u16, grpc: u16, metrics: u16, auth: bool, mtls: bool, pki: &Pki) -> Node {
    let tmp = TempDir::new().unwrap();
    let cfg = config_yaml(tmp.path(), rest, grpc, metrics, auth, mtls, pki);
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_ndb-server"));
    cmd.arg("--config")
        .arg(&cfg)
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    if auth {
        cmd.env("NDB_ROOT_PASSWORD", "root-pw");
    }
    Node {
        child: cmd.spawn().unwrap(),
        rest,
        grpc,
        _tmp: tmp,
    }
}

fn https_client(pki: &Pki, client_identity: bool) -> reqwest::Client {
    let mut b = reqwest::Client::builder().add_root_certificate(
        reqwest::Certificate::from_pem(pki.ca_pem.as_bytes()).unwrap(),
    );
    if client_identity {
        b = b.identity(
            reqwest::Identity::from_pem(
                format!("{}{}", pki.user_cert, pki.user_key).as_bytes(),
            )
            .unwrap(),
        );
    }
    b.build().unwrap()
}

async fn wait_ready(cli: &reqwest::Client, rest: u16) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(r) = cli
            .get(format!("https://127.0.0.1:{rest}/api/v1/ready"))
            .send()
            .await
            && r.status().is_success()
        {
            return;
        }
        assert!(Instant::now() < deadline, "server never became ready");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// TLS on both listeners, no client CA: HTTPS REST works, plaintext
/// fails on both; gRPC serves over TLS with the test CA root.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tls_serves_both_listeners() {
    let pki = pki();
    let node = spawn(free_port(), free_port(), free_port(), false, false, &pki);
    let cli = https_client(&pki, false);
    wait_ready(&cli, node.rest).await;

    // Plaintext REST is rejected at the TLS layer.
    assert!(
        reqwest::get(format!("http://127.0.0.1:{}/api/v1/ready", node.rest))
            .await
            .map(|r| !r.status().is_success())
            .unwrap_or(true)
    );

    // gRPC over TLS serves public services.
    let ch = Channel::from_shared(format!("https://127.0.0.1:{}", node.grpc))
        .unwrap()
        .tls_config(
            ClientTlsConfig::new().ca_certificate(Certificate::from_pem(&pki.ca_pem)),
        )
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut adm =
        ndb_grpc::proto::administration_service_client::AdministrationServiceClient::new(ch);
    adm.info(ndb_grpc::proto::Empty::default()).await.unwrap();

    // Plaintext gRPC cannot establish a session.
    let mut plain = ndb_grpc::proto::administration_service_client::AdministrationServiceClient::new(
        Channel::from_shared(format!("http://127.0.0.1:{}", node.grpc))
            .unwrap()
            .connect()
            .await
            .unwrap(),
    );
    assert!(plain.info(ndb_grpc::proto::Empty::default()).await.is_err());
}

/// mTLS: client CA configured — TLS requires a client cert, and gRPC
/// authenticates by cert CN when no bearer token is presented.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mtls_client_cert_cn_authenticates_grpc() {
    let pki = pki();
    let node = spawn(free_port(), free_port(), free_port(), true, true, &pki);
    let cli = https_client(&pki, true);
    wait_ready(&cli, node.rest).await;

    // Login as root (bearer) → create the user the client cert names.
    let r = cli
        .post(format!(
            "https://127.0.0.1:{}/api/v1/auth/login",
            node.rest
        ))
        .json(&json!({"name": "root", "password": "root-pw"}))
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success());
    let token = r.json::<serde_json::Value>().await.unwrap()["token"]
        .as_str()
        .unwrap()
        .to_string();
    let r = cli
        .post(format!(
            "https://127.0.0.1:{}/api/v1/admin/users",
            node.rest
        ))
        .bearer_auth(&token)
        .json(&json!({"name": "mtls_user", "tenant": "_ndb", "roles": ["admin"]}))
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success());

    // No client cert → the TLS handshake itself is refused.
    let ch = Channel::from_shared(format!("https://127.0.0.1:{}", node.grpc))
        .unwrap()
        .tls_config(
            ClientTlsConfig::new().ca_certificate(Certificate::from_pem(&pki.ca_pem)),
        )
        .unwrap()
        .connect()
        .await;
    if let Ok(ch) = ch {
        // Some stacks defer the handshake failure to first use.
        let mut dbs =
            ndb_grpc::proto::database_service_client::DatabaseServiceClient::new(ch);
        assert!(dbs
            .list_databases(ndb_grpc::proto::Empty::default())
            .await
            .is_err());
    }

    // Client cert CN=mtls_user, no bearer token → authenticated as the
    // directory user via the Authz cert hook.
    let ch = Channel::from_shared(format!("https://127.0.0.1:{}", node.grpc))
        .unwrap()
        .tls_config(
            ClientTlsConfig::new()
                .ca_certificate(Certificate::from_pem(&pki.ca_pem))
                .identity(Identity::from_pem(&pki.user_cert, &pki.user_key)),
        )
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut dbs = ndb_grpc::proto::database_service_client::DatabaseServiceClient::new(ch);
    dbs.list_databases(ndb_grpc::proto::Empty::default())
        .await
        .unwrap();
}
