# bento-hancho

> A *hancho* is the technical manager or team leader (Japanese: chô) in one part of the process or a small group (Japanese: han).

bento-hancho is a middleware for Bento clusters to improve scalability, performance, and reliability.

# Development
## Testing
`boundless` is included as a submodule to provide test utilities. 

To run tests that require a Bento cluster:
```shell
# Start postgres instance
pushd ./boundless/bento && ./scripts/docker-setup.sh && popd

# Run tests
DATABASE_URL=postgres://postgres:password@localhost:5432/bento_test cargo test ...

# Destroy postgres instance
pushd ./boundless/bento/ && scripts/docker-cleanup.sh && popd
```