# Sourced by demo.tape before the recording shows anything: runs a server of
# its own, writes the million orders the demo loads, and opens two shells on
# that server in a tmux split, the top one for `\watch`. Everything it made is
# removed once tmux exits.

demo_repo=$(git rev-parse --show-toplevel)
demo_dir=$(mktemp -d)
export PATH="$demo_repo/crates/target/release:$PATH"
export GNITZ_TARGET="$demo_dir/gnitz.sock"
# A history of the demo's own, so no hint of the recording host's shows.
export XDG_DATA_HOME="$demo_dir/share"

gnitz-server --workers=4 "$demo_dir/data" "$GNITZ_TARGET" >"$demo_dir/server.log" 2>&1 &
demo_server=$!

python3 - >"$demo_dir/million_orders.sql" <<'EOF'
import random

# Ids from 1000 on, clear of the demo's own orders.
random.seed(1)
customers = ["ann", "bob", "cat", "dan", "eve"]
for batch in range(100):
    rows = ",".join(
        f"({1000 + batch * 10_000 + i}, '{random.choice(customers)}', {random.randint(1, 100)})"
        for i in range(10_000)
    )
    print(f"INSERT INTO orders VALUES {rows};")
print("\\echo 1,000,000 orders loaded")
EOF

until [ -S "$GNITZ_TARGET" ]; do sleep 0.1; done
cd "$demo_dir"
clear

tmux -L gnitz-demo -f "$demo_repo/docs/demo/tmux.conf" \
    new-session gnitz \; \
    select-pane -T 'session 1' \; \
    split-window -v -l 45% gnitz \; \
    select-pane -T 'session 2'

cd "$demo_repo"
kill "$demo_server"
wait "$demo_server"
rm -rf "$demo_dir"
