# tether

Your laptop and phone, tethered to the box your code runs on.

## Install

On Linux (x86_64 or arm64):

```sh
curl -fsSL https://raw.githubusercontent.com/anthonyb8/tether/main/install.sh | sh
```

It installs the latest release to `~/.local/bin` when that is on PATH, else `/usr/local/bin`, after checking the download against its published SHA-256.
It also adds `tether browser` to your app launcher (rofi, GNOME, KDE and the like), through `~/.local/share/applications/tether-browser.desktop`.
Set `TETHER_VERSION=v0.0.1` before `sh` to install a specific release.
From source, the only way on macOS, which releases no longer cover or test: `cargo install --git https://github.com/anthonyb8/tether`.

## Connect the laptop

On the laptop:

```sh
tether connect [host]      # connects in the background, now and at every login
tether connect --stop      # disconnects, and stops connecting at login
tether connect --foreground [host]   # runs in this terminal instead, until Ctrl-C
tether status              # connected to server, in the background, for 2h 5m
```

`tether connect` sets itself up as a login service, a systemd user unit on Linux or a launchd agent on macOS, starts it, and returns once the connection is up.
Running it again, say with another host, replaces the service.
Its messages go to `journalctl --user -u tether-connect` on Linux and `~/Library/Logs/tether-connect.log` on macOS.
`tether status` on the laptop says whether it is connected, still connecting, or not running, and names anything else holding the proxy port, such as an old `devproxy`.

The connection is one SSH connection to the server carrying a SOCKS proxy on `127.0.0.1:1080`, in which `localhost` is the server's.
It reconnects on its own after sleep or a dropped network, waiting 1 s and doubling to 30 s between tries.
It uses the system `ssh`, so the host is anything your `~/.ssh/config` knows, Tailscale SSH included, and needs key, agent or Tailscale authentication since it never prompts.
On Linux, `tether connect` passes your session's display and `SSH_AUTH_SOCK` to the service, so it can open browser windows and use your agent.
If tabs stop opening after you log in again, your desktop is not sharing its display with systemd: have it run `dbus-update-activation-environment --systemd DISPLAY WAYLAND_DISPLAY` at startup, as most desktops already do.

For a browser where `localhost` is the server's:

```sh
tether browser [host]
```

It runs `tether connect` first if nothing is connected, and opens a Chromium-family browser (Chromium, Chrome, Brave or Edge) with its own profile in `~/.config/tether/chromium`, or Firefox with its own profile in `~/.config/tether/firefox` when no Chromium-family browser is installed or `browser` names Firefox.
In that profile every request goes through the proxy, `localhost` included, so every dev server, an API the page calls on `127.0.0.1` and OAuth callbacks to `localhost` work unchanged; the rest of the browser is untouched.
`tether open` on the server opens its URL as a new tab in that profile.

Each setting comes from the command line, then the environment, then `~/.config/tether/config.toml`, then the default:

| Setting | Env | Config key | Default |
|---|---|---|---|
| SSH host of the server | `TETHER_HOST` | `host` | `server` |
| Local SOCKS port | `TETHER_PORT` | `port` | `1080` |
| Browser, a command or path | | `browser` | the first Chromium-family browser found, else Firefox |
| Screenshot folder to send from, Linux only | | `screenshots` | Spectacle's, `Screenshots` in the pictures folder `~/.config/user-dirs.dirs` names, else `~/Pictures/Screenshots` |
| Port on which the tether browser can be driven, see below | | `debug_port` | unset: it cannot be |

### Drive the tether browser from the server

An agent on the server can drive the tether browser on your laptop, over the Chrome DevTools Protocol (CDP).
It is off unless you turn it on, in `~/.config/tether/config.toml` on the laptop:

```toml
debug_port = 9222
```

**Whatever can reach that port fully controls the tether browser's profile.**
It can read and act in every page, use every site you are signed in to there, and copy the cookies that keep you signed in.
The port has no password, so that means any process on the laptop or the server, another user's included.
Set it only when you trust everyone with an account on both machines, and keep sign-ins you would not hand to an agent out of that profile.

Then run `tether connect` again, close every tether browser window, and run `tether browser`: a browser that is already open does not start listening.
`tether browser` starts Chromium listening on the laptop's `127.0.0.1`, and `tether connect` forwards the same port from the server's `127.0.0.1`.
Pick a port nothing else uses on either machine: if another program on the laptop holds it, that program is what the server reaches.

On the server, point a CDP browser MCP at the port, such as [chrome-devtools-mcp](https://github.com/ChromeDevTools/chrome-devtools-mcp) in Claude Code:

```sh
claude mcp add chrome-devtools --scope user -- npx -y chrome-devtools-mcp@latest --browser-url=http://127.0.0.1:9222
```

`tether status` on the laptop says whether the port is forwarded, or why not:

```
debug port: up: http://127.0.0.1:9222 on server drives the tether browser
```

It says nothing of the browser itself: with the forward up and no tether browser open, the MCP cannot connect until you run `tether browser`.

The forward is an SSH connection of its own, so a port already taken on the server costs only the forward: `tether connect` keeps the rest up and tries again, up to every 30 s.
After sleep or a change of Wi-Fi it can take half a minute longer than the rest to come back, until the server lets go of the old connection's port.
It comes and goes with the main connection, and needs nothing new from the tether on the server.
A `LocalForward` or `RemoteForward` for the server in your `~/.ssh/config` stops it, since the main connection already holds that port; `tether status` shows ssh's error.
An sshd with `GatewayPorts yes` opens every forwarded port to its network whatever tether asks for.
On a Linux server tether notices, closes the forward at once and does not try again until `tether connect` is restarted; on any other server, check that setting yourself.
Firefox is not supported: with `debug_port` set it opens as usual, and `tether browser` and `tether status` say it cannot be driven.

## Open tabs on the laptop from the server

While a laptop is connected, on the server:

```sh
tether open http://localhost:5173   # opens a tab on the laptop; exits 1 with a reason if it cannot
tether notify "tests passed"         # a desktop notification on the laptop, same exit codes as open
tether status                       # connected: <laptop>, for 2h 5m, a line per laptop; exits 1 if none is connected
tether bench                        # measures the link against tether's budgets; exits 1 if one fails
```

Notifications use `notify-send` on Linux (from libnotify) and `osascript` on macOS.
`open` takes only http and https URLs and waits up to 2 seconds for the laptop to confirm, so it works as `BROWSER="tether open"` and a caller can fall back when it exits 1 with `tether: no browser connected`.
`connect` runs `tether relay` on the server over the same SSH connection, so the server needs tether installed too; without it, `connect` keeps the proxy and says so.
The laptop and the server talk over that connection in binary frames, either side can start a request, and small messages such as a tab to open go ahead of large transfers.
Both sides need the same release of tether: when one is older, `connect` keeps the proxy, tabs, notifications, the clipboard and the mirror stay off, and `tether status` on either side names the one to upgrade.
Set `TETHER_DEBUG=1` before `tether connect --foreground` to print every frame the laptop sends and receives to stderr.
Several laptops can be connected at once, and `tether status` lists each, the most recent first.
The most recent gets the tabs and notifications, and the one before takes over again when it leaves.
On the server one `tether hub` serves every connected laptop: the first laptop's relay starts it as a systemd user service started by its socket (`tether-hub.socket` and `tether-hub.service` in `~/.config/systemd/user`), or as a plain process where there is no user systemd, and it exits a moment after the last laptop leaves.
`bench` takes about 10 seconds, or `--window <secs>` plus a moment, and prints one line per budget with what it measured for the most recent laptop: the round trip to it (median under 100 ms), idle CPU of `tether connect` on the laptop and of tether on the server, the hub and that laptop's relay together (each under 0.5%), tether's own messages on the idle link (under 1024 B a minute; ssh's keepalives are not counted), and how long 1 MB takes to cross from that laptop to the server on the link, as a screenshot's bytes do (under 1 s); it times that transfer alone, not noticing the file, reading it or saving it on the server.
With the mirror on, it also times a file saved in a tree of its own in `~/.local/state/tether/probe` until a laptop with the mirror on has it (under 2 s), and reports the CPU and bytes the mirror used in the window on a line of its own, which the idle lines leave out, so an agent at work does not fail them.

## Share the clipboard

Text and images copied on one connected machine paste on every other, and on the server, with nothing to run:

```sh
tether clipboard pause    # copies stay on this machine, and others' stay off it
tether clipboard resume   # shares the clipboard again
tether clipboard status   # shared, paused, or off and why
```

`tether connect` watches the clipboard through the Wayland data-control protocol, which KDE Plasma and wlroots desktops such as sway offer, and sends each copy to the server.
GNOME offers no data-control, so there tether shares the X11 clipboard of GNOME's XWayland instead, which GNOME keeps in step with its own both ways.
tether stays connected to XWayland while it shares it, which keeps an XWayland GNOME starts on demand running, at a few MB.
The server's `tether hub` keeps the newest copy and sends it to every other connected machine, which puts it on its own clipboard.
A machine that connects gets the newest copy too.
When two machines copy at once, the later copy wins on every machine, and a copy that arrives is never sent back.
A copy a password manager marks secret, as KeePassXC does, never leaves the machine it was copied on.
Text over 1 KB is compressed on the way.
A pause lasts until `tether clipboard resume` or the end of the login.
The clipboard is watched only on Linux with Wayland: on macOS, and in an X11 session, it stays off.
On a Wayland desktop with neither data-control nor XWayland it stays off too, and `tether status`, `tether clipboard status` and `tether connect`'s log say why; restart `tether connect` after switching to a desktop that has one.
A `tether connect` started before the desktop, or before XWayland, waits for it, and shares the clipboard once it is up.

An image, such as a screenshot copied to the clipboard, goes to the server as soon as it is copied, since that is where it is pasted.
Every other machine is told only that there is one, and fetches it from the server when something there pastes it.
Images are known by a BLAKE3 hash of their bytes, so one copied twice, or pasted twice, crosses once.
The server keeps up to 256 MB of them in `~/.cache/tether/images`, and each machine up to 64 MB in `tether-images` in its runtime directory, which goes at logout; each drops the least recently used first.
An image over 64 MiB is not shared, and `tether connect`'s log says so.

The server has no display, so nothing there could read a clipboard: tether answers there for `wl-paste`, `wl-copy` and `xclip` instead.
A program on the server that pastes through them, such as Claude Code on Ctrl+V, gets the shared clipboard, and one that copies through them, as `echo hi | wl-copy` does, puts it on every connected machine.
They are links to tether, which `tether relay` adds next to tether when a laptop connects, as `~/.local/bin/wl-paste` and the like, when that directory is on PATH; it never replaces a file already there, and the links work only where that directory comes before the real tools on PATH.
`tether status` on the server ends with a line saying where they are, or why a paste there misses them: the directory is not on PATH or not writable, a real tool comes first on PATH, or a file of that name is already there.
When `WAYLAND_DISPLAY` names a live display, the `wl-paste` and `wl-copy` links run the real tools instead, the next of that name on PATH, and `xclip` does the same when `DISPLAY` does, so a desktop on the server keeps its own clipboard.
`xclip` answers only for `-selection clipboard`, not the primary selection.
With no machine connected, they exit 1 at once, saying so.
`wl-paste --type image` pastes the image whatever its type, as `wl-paste` does.

## Send screenshots to the server

A screenshot saved on a connected machine is on the server within a second, as `~/Screenshots/latest.png`, and on the shared clipboard, so Ctrl+V there pastes it.
`tether connect` watches the folder screenshots are saved in, Spectacle's `~/Pictures/Screenshots` unless `screenshots` in `~/.config/tether/config.toml` names another, such as `screenshots = "~/Pictures/Shots"`.
It sends each PNG, JPEG or WebP image once whoever wrote it has closed it, so a file still being written never crosses, and leaves anything else in the folder alone.
A folder that does not exist yet is watched for, and used once it is made.
The server saves each as `~/Screenshots/<time>-<machine>.png`, such as `2026-12-11_14-03-27-laptop.png`, keeping a JPEG's or WebP's own extension.
`latest.png` is a link to the newest, moved into place whole, so it never names half a screenshot; after a JPEG it is `latest.jpg` instead, so its name never lies about its type.
Screenshots tether saved over 30 days ago are removed as each new one arrives; nothing else in `~/Screenshots` is touched.
A screenshot's bytes cross as a copied image's do, by hash, so one Spectacle both copies and saves crosses once.
While `tether clipboard pause` is in effect, screenshots are still saved on the server, but not put on the clipboard.
A screenshot over 64 MiB is not sent, and `tether connect`'s log says so; one taken while not connected stays on the machine.
Screenshots are sent only from Linux for now: on macOS the folder is not watched.

## Mirror the server's trees to the laptop

Each git worktree under the server's mirror roots is kept on every connected laptop that turns the mirror on, at the same path, on the same branch or detached HEAD and at the same commit, commits never pushed included, so the laptop has them when the server is down.
Turn it on in `~/.config/tether/mirror.toml` on the laptop:

```toml
enabled = true
```

On the server the same file can name the folders whose trees are mirrored, `roots = ["~/.treehouse"]` by default, and each tree's folders outside it that follow it, `folders = ["~/.claude/projects/{key}", "~/.local/state/keel/runs/{key}", "~/.local/state/keel/runs/archive/{key}"]` by default, where `{key}` is the tree's path with each `/` and `.` as `-`, as Claude and keel name them.
The laptop needs the same home as the server, since each tree goes to the same path; one with another home refuses the mirror, and says so.

```sh
tether mirror status   # each mirrored tree, and whether it is in step or how far behind
```

On the server it lists each laptop and its trees; on a laptop, its own, as the server sees them, or as last updated while not connected, with when each last caught up.

The server's `tether hub` watches each tree's HEAD and its repository's branches with inotify, so nothing polls, and a commit, a checkout or a new tree reaches the laptop within 2 seconds.
Each repository goes whole each time: every local branch, not only those checked out, with its upstream, the remotes' URLs, and each tree, with a git bundle of only the commits the laptop lacks.
Each upstream's tracking ref, such as `origin/main`, crosses too, so how far a branch is ahead of its remote reads the same on the laptop.
A remote that is a path on the server's disk, rather than a URL to another machine, stays behind, with its tracking refs and any upstream on it.
A repository's first copy goes as a full bundle, in pieces of 16 MiB on the link's bulk stream, so tabs and the clipboard are never held up behind it, and that copy can take a while for a large repository.
On the laptop each repository is a repository of tether's own in `~/.local/state/tether/mirror/repos` (`$XDG_STATE_HOME/tether` when set), and each tree a worktree of it; tether never touches a clone of yours.
When a tree's HEAD moves on the server, only its branch, HEAD and index move on the laptop, never its files; a new tree is checked out once as it is added.
Its working files follow on their own: each file saved in a tree on the server, tracked or untracked and not ignored by git, is on the laptop at the same path within 2 seconds, and each one removed is removed there, with any folder it leaves empty.
The hub watches every folder of each tree with inotify, leaving out the folders `.gitignore` ignores, such as `node_modules` or `target`, so nothing polls and nothing ignored ever crosses.
A burst of saves, as a formatter or a checkout makes, goes in one batch once the files are quiet for 200 ms, or each second while they are not; a rename goes as the old path removed and the new one saved.
Each file goes whole and compressed on the bulk stream, keeping its executable bit, and a link as a link; one saved again unchanged is not sent again.
A file over 32 MiB once compressed is not sent, and `tether mirror status` names it.
Each time a laptop joins, after it sleeps, loses the link or the hub restarts, its copy of each tree catches up, so only what changed while it was away crosses, at a cost that grows with the changes rather than with the trees.
The laptop lists, for each tree, its HEAD, each file it holds outside HEAD with its BLAKE3 hash, and each file in the tree's folders with its length, read from its own disk; the hub compares that with `git status` on the server, and sends only what differs, the way a save goes.
Files already changed on the server when the hub starts go with it, and so does a file the laptop holds outside HEAD that the server no longer has or ignores, which is removed there.
A transcript the laptop holds goes from the length its copy has, unless the copy's first 64 KiB are not the server's, as after the session was rewritten, when it goes whole.
A tree whose saves may have gone unseen, as when inotify dropped events, a batch failed, or a `.gitignore` changed which folders count, is marked in `tether mirror status` and caught up at once, without waiting for the laptop to join again.
The laptop keeps only when each tree last caught up, in `~/.local/state/tether/mirror/caught-up.json`, which `tether mirror status` there shows.
The laptop writes each file beside its place and moves it in whole, only inside a tree tether made there.
Each tree's folders follow too, so its Claude transcripts are there for `claude --resume` and its keel run for `keel status` on the laptop, at the same paths.
A transcript, or any `.jsonl` or `.tsv` file, only grows, so each reply sends only the whole lines added since the laptop's copy, never a line still being written.
The laptop takes those bytes only when its copy is the length they were sent for, and says its length otherwise, so the hub sends from there, or the file whole when the copy is longer.
Any other file, such as keel's `status.json`, goes whole each time it is written, and a file made or renamed in goes whole, in pieces of 8 MiB for a long transcript.
A laptop's first copy of a folder carries the files written in it in the last 7 days; an older session crosses once it changes.
When keel stops a run and moves its folder into the archive, the laptop's copy goes from the run's folder and appears in the archive.
The laptop writes only into a folder its own `folders` name for a tree tether made there, inside its home, never through a link, and keeps the folders it makes private to you.
A server with its own `folders` needs the same `folders` in the laptop's `mirror.toml`, or the laptop refuses them.
A removal never makes a folder there, and a folder its removals leave empty, as a run's is once it moves to the archive, goes too.
At most two large mirror messages, batches of files and pieces of a bundle, are on their way to a laptop at once, so a first copy of many trees holds little of the server's memory.
A tree removed on the server is removed on the laptop too, and so is a repository whose trees under the roots are all gone, with tether's copy of it, when the laptop next joins.
A folder at a tree's path that tether did not make, any folder whose `.git` does not point into tether's repositories, is left untouched, and `tether mirror status` names it.
With `enabled` unset, nothing is sent to the laptop.
The server's side runs only on Linux.

## Take over on the laptop when the server is down

```sh
tether takeover          # on the laptop: carry on with every mirrored tree here
tether takeover --force  # the same, though the server still answers
```

`takeover` makes the laptop the writer of every tree the mirror holds there, and lists each with the `claude --resume` commands to carry on with, to run in the tree.
It first checks the server is down: when `tether connect` says it is connected, or the server answers `ssh <host> true` within 10 seconds all told, it warns and takes nothing over without `--force`, since the two would then go on apart.
A laptop that is offline itself reaches nothing, which counts as the server being down.
It runs with or without `tether connect`, as after the laptop restarts, and leaves a running one as it is, so the clipboard and the proxy carry on.
It prints when the laptop was last in touch with the server, the time the last message arrived from it, which `tether connect` writes down about every 30 seconds while the link is up, so a laptop waking from sleep does not count its wake, and marks a tree that was not fully caught up when the link dropped, as when a catch-up or a bundle was cut off part way.
Each tree lists its Claude sessions last on its current branch with something said in them, newest first, at most 5 and how many older, each with its title, or its first prompt, and how long ago it last changed.
Sessions are read from the folder the laptop's first `folders` template names, `~/.claude/projects/{key}` by default.
To run the app, `keel stack up` in its tree; tether does not start it.
What is taken over is kept in `~/.local/state/tether/mirror/takeover.json`, written through to the disk, so it outlasts `tether connect`, a reboot and a power cut, with how each tree stood: its HEAD, branch, the git tree of its working files not ignored, and the length and BLAKE3 hash of each file in its folders, which handing it back compares with the server's.
From then on the laptop writes nothing of the server's to those trees or their repositories, and tells the hub each time it joins, so a server that comes back sends them nothing, and `tether status` and `tether mirror status` there warn that the laptop has taken each over and that work in it on the server blocks handing it back.
When `tether connect` is still linked to the server, as with `--force`, `takeover` tells the server through it at once rather than at the next join.
Running `takeover` again changes nothing and lists the trees again; a tree mirrored since is taken over then.
A takeover waits for a write of the server's already under way on the laptop to finish before it records how the trees stand, and none starts after it.

## Hand the trees back to the server

```sh
tether handback                # on the laptop, once the server is back: the server writes the trees again
tether handback --keep laptop  # in a tree changed on both, the laptop's version wins
tether handback --keep server  # in a tree changed on both, the server's version wins
```

`handback` gives every tree taken over back to the server, through `tether connect`, and fails with a message when it is not linked to the server rather than starting a link of its own.
For each tree it sends what changed on the laptop since the takeover: new commits as a git bundle, the branch moved to them, the files changed since, whole, and the lines added to its transcripts and run files.
The server checks each tree first, and the tree stays with the laptop, named with the reason, when a process on the server has its working directory in it, given by its pid and command, or when the server changed it too since the takeover: its HEAD, branch, working files not ignored, or a file in its folders, such as a transcript added to on both sides.
`--keep laptop` or `--keep server` says which version wins in every tree changed on both.
The losing side is saved first, where it was: its working files as a commit on its HEAD, under `refs/tether/kept/<time>` in its repository, and its changed transcripts and run files copied to `~/.local/state/tether/kept/<time>/`, by their path under the home directory.
`handback` prints where each went.
With `--keep server`, the laptop's changed transcripts and run files are removed only once every tree has landed, so the server's come back whole, and a handback run again after one that failed reuses the same saved copy.
A tree made on the laptop during the takeover goes too: any worktree of the laptop's copy at a path the server lacks, even one taken over that the server removed meanwhile, is made on the server at the same path with `git worktree add`, on its branch or detached, with its files that differ from HEAD and its transcripts and run files sent whole.
A branch made on the laptop is made on the server only where it has no branch of that name; one made there meanwhile counts as moved on both.
Such a tree is a plain git worktree that treehouse has not provisioned, so its ignored files, such as `.env` and dependencies, are not there, and `handback` says so, or that the tree was made again where the server had removed it.
Trees and branches made on the laptop go only with every tree of their repository, as once the server writes a repository again the mirror removes any tree or branch of it the server lacks: while one tree of it stays with the laptop, every tree of it stays.
A path the server cannot use, as one with files in it, a worktree of another repository, one inside another tree or checkout, one below a link, or one outside the server's home or mirror roots, keeps the repository on the laptop, named with what holds it, until it is freed and `handback` runs again.
The server holds what the laptop sends and writes it into a tree only at the end, after checking the tree still stands as the laptop last saw it, unless the laptop's version wins over the server's, that each branch and HEAD is where the laptop says, and that each path to make a tree at is still free; otherwise it changes nothing.
So a handback cut off part way leaves the server as it was, and running it again starts afresh; a tree or branch made for a return that fails at its last steps is removed again.
It refuses any object id that is not 40 or 64 lowercase hex characters, any branch name git would not take or that holds a space or a control character, and any path to make a tree at that is not absolute and written plainly.
Once a tree has landed, the server compares it again, and the laptop gives it back only when the server has it as the laptop does.
The laptop clears its record of each tree handed back only after every tree sent has landed, then the server writes it again and mirrors it to the laptop, catching up from where the handback left it, without sending back what the handback wrote.
While a tree is handed back, the server writes into nothing but it and its folders, and no path the laptop sends may leave them.
Running `handback` again hands back what is still the laptop's.

## Share a port with your phone

On the server, with a dev server on port 5173:

```sh
tether share 5173      # prints https://<host>.<tailnet>.ts.net:5173 and a QR code
tether shares          # lists what is shared
tether origin 5173     # prints the address alone, for a start script's allowed hosts
tether unshare 5173
```

The phone needs only the Tailscale app, signed in to the same tailnet.
`share` runs `tailscale serve`, so the port is reachable from your tailnet and never the public internet.
Once per tailnet, turn on MagicDNS and HTTPS Certificates at https://login.tailscale.com/admin/dns; the first `share` on a tailnet without Serve prints the link to enable it and waits.

### Share a port with the internet

```sh
tether share --public 5173   # prints https://<host>.<tailnet>.ts.net, :8443 or :10000
```

`share --public` runs `tailscale funnel`, so anyone with the address can reach the port, with no Tailscale app.
Funnel listens only on HTTPS ports 443, 8443 and 10000, so the address takes the first of them nothing else listens on, and `share --public` fails when all three are taken.
`tether shares` marks public shares with `(public)`, and `tether unshare 5173` stops the public share as well as the tailnet one.
tether never resets the Serve or Funnel config, so shares made by hand or by other tools stay as they are.
Funnel must be allowed in the tailnet policy; when it is not, `share --public` prints Tailscale's link to enable it.

## Make an app work on the phone

An app opened on the phone is at `https://<host>.<tailnet>.ts.net:<port>`, not `localhost`.
Anything the app bakes `localhost` into breaks there: its API URL, its auth redirects, a dev server's list of allowed hosts.
No tool can fix that from outside, so each app takes a small, one-time change, the same shape in every stack.

**First, call the API on a relative path.**
When the page calls `/api/...` and the dev server proxies that to the backend, one origin serves everything, and most of the rest below goes away.
Share only the dev server's port.

**Then allow the tailnet address.**
`tether origin <port>` prints it, so a start script can pass it in rather than hard-coding a tailnet name.
The usual settings, by stack:

| Stack | Setting |
|---|---|
| Vite | `server.allowedHosts: ['.ts.net']`, and `server.proxy: { '/api': 'http://localhost:8000' }` for the relative API path |
| Next.js | `allowedDevOrigins: ['*.ts.net']` in `next.config.js`, and `rewrites()` from `/api/:path*` to the backend |
| Supabase | the app's origin in `additional_redirect_urls` under `[auth]` in `supabase/config.toml`, so sign-in redirects back to it; reach the API through the dev server's proxy, or `tether share 54321` and point the client at `tether origin 54321` |
| Rails | `config.hosts << ".ts.net"` in `config/environments/development.rb` |
| Django | `".ts.net"` in `ALLOWED_HOSTS`, and the app's origin from `tether origin` in `CSRF_TRUSTED_ORIGINS` |

Check them against your framework's version: these settings move between releases.

## Wire it into other tools

tether needs no plugin anywhere; it plugs in through plain commands.

- **`$BROWSER`.** On the server, `export BROWSER="tether open"` makes a tool that honours `$BROWSER` and splits it into words, as `gh` does, open its page on the laptop.
  For a tool that takes `$BROWSER` as a single program, point it at a two-line script that runs `exec tether open "$@"`.
  When no laptop is connected, `tether open` exits 1 with `tether: no browser connected`, so a tool that checks the exit status can print the URL instead.
- **Scripts and agents.** `tether open "$url" || echo "$url"` opens a page where you are, or falls back to printing it; `tether notify "done"` says a long task finished.
- **harness.** `harness stack up` prints the app's URL; with `tether browser` on the laptop it opens as printed, since `localhost` there is the server's.
  tether replaces harness's `devproxy`, with the same default host and port, so `tether browser` works where `devproxy browser` did.
- **treetop.** treetop's `o` opens a tree's port in the desktop's browser, or copies the URL to the clipboard over SSH; with `tether browser` open on the laptop, that copied `localhost` URL loads as printed.

## Release

Bump `version` in `Cargo.toml`, then push a matching tag:

```sh
git tag v0.0.1 && git push origin v0.0.1
```

`.github/workflows/release.yml` refuses a tag that does not match `Cargo.toml`, runs the tests, builds static musl binaries for Linux on x86_64 and arm64, and publishes them with checksums as a GitHub release.
