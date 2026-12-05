# The README's demo: `make demo-gif` renders it with VHS
# (https://github.com/charmbracelet/vhs) into demo.gif.

Output docs/demo/demo.gif

Require tmux
Require python3

Set Shell bash
Set FontSize 14
Set Width 830
Set Height 622
Set Padding 8
Set LineHeight 1.0
Set Theme "Catppuccin Mocha"
Set TypingSpeed 30ms
Set Framerate 24

Hide
Type "source docs/demo/setup.sh" Enter
Wait+Screen@30s /public=>[\s\S]*public=>/
# Clear each shell's banner, which names the temporary socket.
Ctrl+L
Ctrl+B
Up
Ctrl+L
Ctrl+B
Down
Sleep 500ms
Show

# A table, and a view over it.
Type "CREATE TABLE orders (id BIGINT PRIMARY KEY, customer TEXT, amount BIGINT);"
Enter
Sleep 800ms
Type "CREATE VIEW revenue WITH (delta = '16 MB') AS"
Enter
Type "  SELECT customer, COUNT(*) AS orders, SUM(amount) AS total"
Enter
Type "  FROM orders GROUP BY customer;"
Enter
Sleep 1s

# The other session follows the view's changes.
Ctrl+B
Up
Type "\watch revenue"
Enter
Sleep 1s
Ctrl+B
Down

# Each write arrives there as a delta: rows with weights.
Type "INSERT INTO orders VALUES (1, 'ann', 30), (2, 'bob', 12), (3, 'ann', 5);"
Enter
Sleep 2.5s
Type "UPDATE orders SET amount = 50 WHERE id = 2;"
Enter
Sleep 2.5s
Type "DELETE FROM orders WHERE id = 1;"
Enter
Sleep 2.5s

# A million more orders, 10,000 to a statement.
Type "\i million_orders.sql"
Enter
Wait+Screen@60s /1,000,000 orders loaded/
Sleep 2s

# A write to the million-row table costs what any one write costs.
Ctrl+L
Type "\timing on"
Enter
Type "UPDATE orders SET amount = 1000 WHERE id = 2;"
Enter
Sleep 4s

Hide
Type "\! tmux -L gnitz-demo kill-server"
Enter
Sleep 2s
