set -e
cc -O2 -shared -fPIC -o /tmp/slowsync.so .github/probe/slowsync.c -ldl
export CARGO_TARGET_DIR=$PWD/target/probe CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
one() { cargo test --no-run "$@" --test sync --message-format=json | python3 -c "
import sys,json
for l in sys.stdin:
    x=json.loads(l)
    if x.get('reason')=='compiler-artifact' and x['target']['name']=='sync' and x.get('executable'): print(x['executable'])"; }
one -p syncbase-server > /tmp/bin-rust
(cd blood/server-tests && one) > /tmp/bin-blood
cat /tmp/bin-rust /tmp/bin-blood
