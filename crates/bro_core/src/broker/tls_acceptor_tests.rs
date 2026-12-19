use super::*;

#[test]
fn requiring_client_cert_without_ca_is_rejected() {
    let cert = CertificateDer::from(vec![0x30, 0x82, 0x01, 0x00]);
    let key = PrivateKeyDer::from(rustls::pki_types::PrivatePkcs8KeyDer::from(vec![
        0x30, 0x48, 0x02, 0x01,
    ]));
    let config = TlsAcceptorConfig::new(vec![cert], key).with_require_client_cert(true);

    assert!(matches!(
        config.build_server_config(),
        Err(MqttError::Configuration(_))
    ));
}
