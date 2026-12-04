use claviron::tls::auth::ClientAuth;

use super::required_client_auth;

#[test]
fn a_hostname_must_require_a_client_certificate_from_a_ca_bundle() {
    let bundle = ClientAuth::ca_bundle("/example/client-ca.pem");
    assert!(required_client_auth(Some(&bundle)).is_ok());

    assert!(required_client_auth(None).is_err());
    assert!(required_client_auth(Some(&ClientAuth::ca_bundle(""))).is_err());

    let store: ClientAuth =
        serde_yaml::from_str("authority: { local: example }")
            .expect("a store authority is a valid declaration");
    assert!(required_client_auth(Some(&store)).is_err());
}
