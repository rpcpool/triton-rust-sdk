//! getProgramAccounts filter rules shared with the account-sync server.

use solana_pubkey::Pubkey;
use solana_rpc_client_api::filter::RpcFilterType;

// Rules match the account-sync server's owner filter limits.
/// Checks a program query against the server's owner filter rules.
///
/// # Arguments
/// * `program` - the program that owns the accounts.
/// * `filters` - the query filters as sent to RPC.
///
/// # Errors
/// The reason the server would refuse the filters.
#[allow(dead_code)]
pub(crate) fn validate(_program: &Pubkey, _filters: &[RpcFilterType]) -> Result<(), &'static str> {
    Err("gPA filter rules are not implemented")
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_rpc_client_api::{config::RpcProgramAccountsConfig, filter::Memcmp};

    const TOKEN: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";

    fn memcmp(offset: usize, len: usize) -> RpcFilterType {
        RpcFilterType::Memcmp(Memcmp::new_raw_bytes(offset, vec![1; len]))
    }

    #[test]
    fn baseline_shapes_pass_server_rules() {
        let shapes: Vec<serde_json::Value> =
            serde_json::from_str(include_str!("../../tests/fixtures/gpa_baseline.json")).unwrap();
        assert_eq!(shapes.len(), 20);
        for shape in shapes {
            let program: Pubkey = shape["program"].as_str().unwrap().parse().unwrap();
            let config: RpcProgramAccountsConfig =
                serde_json::from_value(shape["config"].clone()).unwrap();
            let filters = config.filters.unwrap_or_default();
            assert_eq!(validate(&program, &filters), Ok(()), "{}", shape["name"]);
        }
    }

    #[test]
    fn server_rule_failures_are_refused() {
        let token: Pubkey = TOKEN.parse().unwrap();
        let other = Pubkey::new_unique();
        let cases = [
            (
                "token without key memcmp",
                token,
                vec![RpcFilterType::DataSize(165)],
            ),
            ("token memcmp at offset 64", token, vec![memcmp(64, 32)]),
            ("token short memcmp at offset 0", token, vec![memcmp(0, 8)]),
            ("five filters", other, vec![memcmp(0, 8); 5]),
            ("memcmp over 128 bytes", other, vec![memcmp(0, 129)]),
            (
                "datasize twice",
                other,
                vec![RpcFilterType::DataSize(1), RpcFilterType::DataSize(2)],
            ),
        ];
        for (name, program, filters) in cases {
            assert!(validate(&program, &filters).is_err(), "{name}");
        }
    }
}
