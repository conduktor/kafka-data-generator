use std::{env, fs, time::Duration};

use base64::{Engine, engine::general_purpose::STANDARD};
use rdkafka::ClientConfig;
use ureq::{
    Agent,
    http::Uri,
    tls::{PemItem, RootCerts, TlsConfig, TlsProvider, parse_pem},
};

use crate::Result;

fn optional(name: &str) -> Result<Option<String>> {
    match env::var(name) {
        Ok(v) if !v.is_empty() => Ok(Some(v)),
        Err(env::VarError::NotPresent) | Ok(_) => Ok(None),
        Err(_) => Err(format!("{name} must contain valid UTF-8").into()),
    }
}

fn required(name: &str) -> Result<String> {
    optional(name)?.ok_or_else(|| format!("set {name}").into())
}

pub fn client() -> Result<ClientConfig> {
    let mut config = ClientConfig::new();
    let brokers = required("KAFKA_BOOTSTRAP_SERVERS")?;
    if brokers.contains("://") || brokers.contains('@') {
        return Err("KAFKA_BOOTSTRAP_SERVERS expects host:port pairs without credentials".into());
    }
    let protocol = optional("KAFKA_SECURITY_PROTOCOL")?
        .unwrap_or_else(|| "PLAINTEXT".into())
        .to_ascii_uppercase();
    let (tls, sasl) = match protocol.as_str() {
        "PLAINTEXT" => (false, false),
        "SSL" => (true, false),
        "SASL_SSL" => (true, true),
        "SASL_PLAINTEXT" => (false, true),
        _ => return Err("unsupported KAFKA_SECURITY_PROTOCOL".into()),
    };
    config
        .set("bootstrap.servers", brokers)
        .set("security.protocol", protocol)
        .set("allow.auto.create.topics", "false");

    if sasl {
        let mechanism = optional("KAFKA_SASL_MECHANISM")?
            .unwrap_or_else(|| "PLAIN".into())
            .to_ascii_uppercase();
        if !matches!(
            mechanism.as_str(),
            "PLAIN" | "SCRAM-SHA-256" | "SCRAM-SHA-512"
        ) {
            return Err(
                "KAFKA_SASL_MECHANISM must be PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512".into(),
            );
        }
        config
            .set("sasl.mechanism", mechanism)
            .set("sasl.username", required("KAFKA_SASL_USERNAME")?)
            .set("sasl.password", required("KAFKA_SASL_PASSWORD")?);
    } else if optional("KAFKA_SASL_USERNAME")?.is_some()
        || optional("KAFKA_SASL_PASSWORD")?.is_some()
        || optional("KAFKA_SASL_MECHANISM")?.is_some()
    {
        return Err(
            "SASL settings require KAFKA_SECURITY_PROTOCOL=SASL_SSL or SASL_PLAINTEXT".into(),
        );
    }

    let ca = optional("KAFKA_SSL_CA_LOCATION")?;
    let cert = optional("KAFKA_SSL_CERTIFICATE_LOCATION")?;
    let key = optional("KAFKA_SSL_KEY_LOCATION")?;
    let password = optional("KAFKA_SSL_KEY_PASSWORD")?;
    if !tls && (ca.is_some() || cert.is_some() || key.is_some() || password.is_some()) {
        return Err("TLS settings require KAFKA_SECURITY_PROTOCOL=SSL or SASL_SSL".into());
    }
    if let Some(ca) = ca {
        config.set("ssl.ca.location", ca);
    }
    match (cert, key) {
        (Some(cert), Some(key)) => {
            config
                .set("ssl.certificate.location", cert)
                .set("ssl.key.location", key);
            if let Some(password) = password {
                config.set("ssl.key.password", password);
            }
        }
        (None, None) if password.is_none() => {}
        _ => {
            return Err(
                "set both KAFKA_SSL_CERTIFICATE_LOCATION and KAFKA_SSL_KEY_LOCATION for mTLS"
                    .into(),
            );
        }
    }
    Ok(config)
}

pub struct Registry {
    pub agent: Agent,
    pub url: String,
    pub authorization: Option<String>,
}

impl Registry {
    pub fn from_env(timeout: Duration) -> Result<Self> {
        let url = required("KAFKA_SCHEMA_REGISTRY_URL")?;
        let uri: Uri = url
            .parse()
            .map_err(|_| "invalid KAFKA_SCHEMA_REGISTRY_URL")?;
        let https = uri.scheme_str() == Some("https");
        if (!https && uri.scheme_str() != Some("http"))
            || uri.host().is_none()
            || uri.authority().is_some_and(|a| a.as_str().contains('@'))
            || uri.query().is_some()
            || url.contains('#')
        {
            return Err(
                "use an HTTP(S) Schema Registry URL without credentials, query or fragment".into(),
            );
        }
        let authorization = match (
            optional("KAFKA_SCHEMA_REGISTRY_USERNAME")?,
            optional("KAFKA_SCHEMA_REGISTRY_PASSWORD")?,
        ) {
            (None, None) => None,
            (Some(user), Some(pass)) if https && !user.contains(':') => {
                Some(format!("Basic {}", STANDARD.encode(format!("{user}:{pass}"))))
            }
            _ => return Err("Schema Registry Basic auth requires HTTPS, KAFKA_SCHEMA_REGISTRY_USERNAME (without ':') and KAFKA_SCHEMA_REGISTRY_PASSWORD".into()),
        };

        let mut roots = RootCerts::PlatformVerifier;
        if let Some(path) = optional("KAFKA_SCHEMA_REGISTRY_SSL_CA_LOCATION")? {
            if !https {
                return Err("Schema Registry CA requires HTTPS".into());
            }
            let mut certs = Vec::new();
            for item in parse_pem(&fs::read(path)?) {
                if let PemItem::Certificate(cert) = item? {
                    certs.push(cert);
                }
            }
            if certs.is_empty() {
                return Err("no CA certificates in KAFKA_SCHEMA_REGISTRY_SSL_CA_LOCATION".into());
            }
            roots = RootCerts::new_with_certs(&certs);
        }
        let tls = TlsConfig::builder()
            .provider(TlsProvider::NativeTls)
            .root_certs(roots)
            .build();
        let agent = Agent::config_builder()
            .tls_config(tls)
            .max_redirects(0)
            .timeout_global(Some(timeout))
            .build()
            .new_agent();
        Ok(Self {
            agent,
            url,
            authorization,
        })
    }
}
