# TradeLoop threat model and security boundaries

This project is a **fictional educational trading simulator**. The local UI may display cash and asset units, but they have no monetary value.

## Assets and trust assumptions

- **Primary ledger:** PostgreSQL authoritative mode uses a serialized transaction to apply matched fills, account reservations, ledger entries and an event outbox. The default demo instead uses SQLite.
- **Identity:** opt-in individual accounts use an independent SQLite identity database with salted scrypt password hashes and hashed random opaque sessions. Tokens expire in 8 hours. Five failed sign-ins lock a username temporarily.
- **API access:** individual sessions bind order placement and cancellation to the user's account and remove other accounts and global events from state/WebSocket responses. Admin creation, global audit and metrics endpoints are disallowed in this mode.
- **Event delivery:** the PostgreSQL publisher requires a broker ACK before advancing its cursor. Kafka may redeliver; PostgreSQL consumer rejects duplicate stable IDs and detects conflicting payload fingerprints.

## Not yet defended against

1. An attacker with arbitrary code execution or SQL access on the server. There is no DB row-level isolation or privilege-separated application database role.
2. Password spraying from many IPs, session theft, user-account denial-of-service lockouts, account recovery and malicious registrations at scale.
3. Browser token theft via XSS, WebSocket subprotocol token logging, and absent HTTPS/TLS proxy hardening.
4. A privileged operator changing fictional seed balances, secrets or journal records; no audited administrator workflow.
5. Broker or database quorum failure, network partition, power loss, cross-region failover, retained Kafka replay over unbounded history or disaster-recovery restore.
6. Real financial compliance, identity verification, custodial controls or secure funds handling. No real-money use is supported.

## Operational controls required before ANY public preview

- Independent assessment of user registration, ownership and account authorization.
- TLS termination and secure token transport without logging credentials or WebSocket protocol secrets.
- MFA or robust OAuth/OIDC through a trusted identity provider, refresh/revocation strategy and credentials rotation.
- Strict request throttling and registration abuse protection.
- Disable administrative funding and test-only chaos endpoints in public runtime.
- Replace SQLite identity DB with managed durable identity storage and migration strategy.
- Implement database least privilege, row-level tenant checks, observability, backups and restore drills.
- Multi-node Kafka/PostgreSQL failover and reproducible broker/database outage tests with RTO/RPO objectives.
- Penetration testing and approved deployment on controlled infrastructure.

**Current decision: localhost-only.** Docker binds the exposed simulation services to 127.0.0.1. Do not add public hostnames or publish an externally reachable demo.
