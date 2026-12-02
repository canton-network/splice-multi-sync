# dsync (Pulumi project)

Deploys a 4-node dedicated synchronizer, closely following the public deployment documentation.

Each node also runs the dSync operator app (`splice-sync-operator` chart). It talks to the node's sequencer (installed by the
`sv-canton` stack), uses a database in the node's participant Postgres, and grants unlimited traffic to the mediators and
admitted participants of the dsync. Its API is protected by a dedicated Auth0 API (`syncOperatorApi`, created by the `infra` stack).
