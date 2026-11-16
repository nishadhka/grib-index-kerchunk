# Writing to source.coop with the `source-coop` CLI credentials

How the realization writes **directly** to a source.coop Icechunk store, with short-lived STS credentials from the `source-coop` CLI.
This page collects the method already worked out for the EWC gateway
([`grib-index-kerchunk/ecmwf/ewc-realization/SOURCE_COOP_CREDENTIALS.md`](https://github.com/nishadhka/grib-index-kerchunk/blob/fff429693419c4aa81367abb0331920d05ae9a36/ecmwf/ewc-realization/SOURCE_COOP_CREDENTIALS.md), measured 2026-08-19) and states what changes on Colab.
**No key, token, secret or callback code appears here, and none should be added.** Marks: **[measured]** (in the EWC record), **[untested]** (not run for Colab).

## 1. Reading needs no credentials; only writing does

A public source.coop repository is read **anonymously**:

```python
icechunk.s3_storage(bucket="e4drr-project", prefix="forecasts/...", endpoint_url="https://data.source.coop",
                    region="us-east-1", anonymous=True, from_env=False, force_path_style=True)
```

Use credentials only for the write sink (the new `source_coop` backend of `sink_icechunk.py`, [`01_ROUTINE.md`](01_ROUTINE.md) §2) and for any mirror. Verification reads stay anonymous.

## 2. Install the CLI (no toolchain needed) [measured]

```bash
URL=$(curl -sS https://api.github.com/repos/source-cooperative/source-coop-cli/releases/latest \
      | grep -oE '"browser_download_url": "[^"]*x86_64-unknown-linux-gnu.tar.xz"' | cut -d'"' -f4)
curl -sSL -o sc.tar.xz "$URL"
```

If `xz` is missing, extract with Python's standard library (`lzma` + `tarfile`) and place the `source-coop` binary in `~/.local/bin`.
Check with `source-coop --version`. Do this on the **stable host**, not on the Colab VMs.

## 3. Log in for 12 hours

```bash
source-coop login --duration 12h
```

- `--duration` accepts `3600`, `90s`, `5m`, `12h`, `1d`, and it belongs to `login`, not to `creds`.
- It is a **request**: STS caps it at the role's maximum. Measured 2026-08-19: **11.99 h granted**.
- On a headless host the browser redirect lands on `http://127.0.0.1:<port>/callback?code=…&state=…`, which the browser cannot reach.
  Copy that whole URL and, while `login` is still running (`pgrep -af source-coop`), run on the host:
  `curl "http://127.0.0.1:<port>/callback?code=<CODE>&state=<STATE>"`. It answers `Authentication Successful`.
  The code is single-use and short-lived; if minutes have passed, start again, and treat a pasted callback URL as spent.


**Observed 2026-11-04 (source-coop 0.2.0):**
- The CLI prints **no URL**. It hands the authorization URL to `xdg-open`, so on a machine with a browser one opens by itself, and the callback to `127.0.0.1:<port>` completes the login with nothing to paste.
- On a headless host, or to see the URL, put a stand-in `xdg-open` that records its argument first on the `PATH` for that one process (`PATH=<dir with a script that writes "$1" to a file>:$PATH BROWSER= source-coop login --duration 12h`). The URL is not secret.
- The **listener closes after a few minutes** and each login picks a new random port. A callback address from an earlier login (a different port or `state`) cannot be used, and a code is single-use.
- Do not pass `-v` to capture the URL: it does not print it, and its output may include token responses.
- To check a login without printing anything: `source-coop creds --format env >/dev/null; echo $?` (0 = valid credentials exist).

## 4. Mint and store the credentials

```bash
source-coop creds --format env          # AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_SESSION_TOKEN
```

- It emits **only those three**. The write also needs `AWS_ENDPOINT_URL=https://data.source.coop` and `AWS_DEFAULT_REGION=us-east-1`.
  Writing `creds --format env` straight over an existing `.env` drops them.
- Merge, keep the file private, and check it:

```bash
umask 077
source-coop creds --format env > /tmp/creds.env
{ grep -vE '^(export )?(AWS_ACCESS_KEY_ID|AWS_SECRET_ACCESS_KEY|AWS_SESSION_TOKEN)=' .env
  sed -E 's/^(export )?/export /' /tmp/creds.env ; } > .env.new
mv .env.new .env && chmod 600 .env && shred -u /tmp/creds.env
cut -d= -f1 .env | sed 's/^export //'     # expect all five names
```

- Confirm the granted lifetime:
  `source-coop creds --format credential-process | python -c "import sys,json,datetime as d; x=json.load(sys.stdin); e=d.datetime.fromisoformat(x['Expiration'].replace('Z','+00:00')); print((e-d.datetime.now(d.timezone.utc)).total_seconds()/3600,'h')"`.
- Keep `.env` out of git (`git check-ignore -v .env`). Do not keep `.env.bak-*` copies; their credentials are expired and they escape the ignore rule.
- A helper that fails clearly, as in `daily_run.sh`:

```bash
sc_creds(){ out=$(timeout 120 source-coop creds --format env 2>/dev/null) || return 1
            case "$out" in *AWS_SESSION_TOKEN*) eval "$out";; *) return 1;; esac
            [ -n "${AWS_ENDPOINT_URL:-}" ] || return 1; }
```

## 5. What changes on Colab [untested]

| EWC | Colab |
|---|---|
| workers on EWC VMs write to Ceph; the mirror then uploads to source.coop | workers on Colab VMs write **straight to source.coop** |
| credentials stay on the gateway (the mirror runs there) | the credentials must reach the workers |
| the credential lasts the whole mirror | a worker's runtime is ≤12 h and the credential ~12 h: **both expire at about the same time** |

How the credentials reach a Colab worker, in order of preference:

1. **Through the Dask channel, into the worker process's environment** (`client.run(set_env, creds)`), the way EWC passed them to workers as function arguments
   ("Do not write credentials to the worker VMs"). Nothing touches the VM's disk. The channel must be TLS in production.
2. **Not in the code sent by `colab exec`.** The Colab CLI records every `exec` payload in `~/.config/colab-cli/history/<session>.jsonl`
   (the Colab CLI's own `docs/04_automation_and_utility.md` §4), in plain text on the machine running the CLI.
   A credential in the payload would be saved there.
3. **Not as an uploaded file** (`colab upload`), which writes to the VM disk.

Residual risk: the credential runs inside a third-party VM for up to 12 h. Its scope is write access to the project's source.coop bucket and it expires on its own.
Use a dedicated source.coop identity limited to the intended repository, if the platform allows it **[unverified]**.

## 6. The refresh cycle

A **supervisor** on the stable host, about twice a day:

1. `source-coop login --duration 12h` (with the callback step once; a refresh token may avoid it, see `SOURCE_COOP_CREDENTIALS.md`), then `sc_creds`.
2. Check the granted life is longer than the time to the next refresh, and refuse to start a long step otherwise (as `mirror_all_to_source_coop.sh` does at 426 GB/h).
3. Push the new values to every live worker (`client.run`), and to each new worker at its start.
4. Retire workers older than ~11.25 h, then start staggered replacements.

If the credential expires mid-run, nothing is lost: Icechunk commits are atomic and `build_corpus.py --repair` fills only the missing blocks;
the mirror scripts resume by size comparison.

## 7. The sink, publishing and checking

- One writer at a time. A second writer's commit conflicts and wastes its work.
- Every commit is public the moment it lands, including a `PARTIAL` snapshot. A staging branch fast-forwarded to `main` after `check_chunks.py` is an option **[untested here]**.
- After each season: `check_chunks.py` (count chunks against `channels × dates × 65`, not only dates), then read it back **anonymously** from source.coop.
- Write rate to expect: the Ceph → source.coop mirror ran at **126.5 MB/s (455 GB/h)** with 24 threads **[measured, EWC]**; a Colab → source.coop rate is **not measured**.

## 8. Do not

- paste a key, secret, session token or callback code into a document, commit message or log;
- write credentials to a worker's disk or into `colab exec` code;
- use credentials to read.
