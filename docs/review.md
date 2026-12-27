# Review before merging into `main`

**Date:** 28 December 2026. **Scope:** `main` (`c4ae263`) to `feature/core-features` (`6639a50`), 22 commits, 73 files,
about 7,600 lines added and 450 removed.

**Verdict: merge, now that the findings are corrected.** The review found one privacy leak, one missing precondition and one crash that
a client could cause. All three are corrected on the branch, with one minor point. Nothing else found should stop the merge. The remaining
weaknesses are listed [below](#what-remains-open).

## 1. One merge or three?

The branches are *stacked*: each starts where the one below ends.

```mermaid
gitGraph
    commit id: "main"
    branch fix
    commit id: "fix/startup-and-cassandra-session: 5 commits"
    branch multi
    commit id: "feature/multi-gateway-and-channels: 5 commits"
    branch core
    commit id: "feature/core-features: 12 commits"
```

In Git's terms, *A* is an *ancestor* of *B* if *B* can be reached from *A* by following commits. Merging *B* brings in every ancestor of
*B* that is missing. So one merge is enough if and only if each branch is an ancestor of the next. This was checked, and not assumed:

| Claim | `git merge-base --is-ancestor` |
|---|---|
| `main` is contained in `fix/startup-and-cassandra-session` | yes |
| `fix/...` is contained in `feature/multi-gateway-and-channels` | yes |
| `feature/multi-gateway-and-channels` is contained in `feature/core-features` | yes |

`main` is also 0 commits ahead. Two conclusions follow. There can be **no conflicts**, since only one side changed. And the merged
code is **identical** to the top branch, so whatever was tested there was tested for `main`.

## 2. Method

A test shows that something works in the cases its author thought of. A review looks for the cases nobody thought of. Three
questions were asked:

1. **Is each rule applied on every path?** A message reaches a reader in several ways: live, by push, in the history, by catching up, and as a
   single message. Every rule about *who may see what* was traced through each.
2. **What does the code assume but not check?** For example, that a direct chat has two members.
3. **Does it survive contact with what already exists?** A database made by today's `main` was upgraded with the new code.

A suspicion only counts as a finding once it was **reproduced**. Each correction has a test that failed before it.

**A limitation.** The reviewer also wrote most of this code. Authors overlook the same things twice. A second person should read at least
`app/logins.py`, `app/blocking.py` and `app/sync.py`, where mistakes would cost the most.

## 3. Findings, corrected

### Finding 1: a reaction reveals the past

**Severity: high. Privacy.** The rule is that new members don't see what a group said before they joined. The history obeyed it. But when
somebody reacts to a message or edits it, everyone is sent *the whole message as it is now*. Carol joins, Bob taps 🎉 on an old message,
and Carol receives the text of "Carol mustn't know".

It was reproduced on two paths, live delivery and catching up. Push notifications had the same gap for late deliveries, though they contain
no text.

**Why it happened.** Two features were each correct. *Hiding older messages* (feature 4) was written when only new messages were delivered.
*State transfer* (feature 6) then began to deliver old messages again. Neither chapter is wrong, but together they are. Chapter 9 even
states the lesson, "one rule on every path", and applies it only to blocking. **Features interact, and testing each alone can't show it.**

**Correction.** `sent_since` in `app/events.py` compares the time of the *message*, not of the event, with the time of joining. All three paths use it.

### Finding 2: a direct chat with three people

**Severity: medium. Missing precondition.** `POST /chats` accepted any number of members without `is_group`. The blocking code asks "is one other person
here?" to recognise a direct chat. With three members the answer is no, so a blocked person could still write there. Such a chat has no admin
either, and nobody can be removed from it.

**Correction.** A direct chat needs exactly one other person. Chats that already exist are left alone.

### Finding 3: one character ends the connection

**Severity: low. Robustness.** Text may contain the character NUL (`\u0000`), and JSON allows it. Postgres can't store it. A message containing it raised an
error that nobody caught, and the socket closed with 1006. An app that resends unacknowledged messages would do so again, forever.

**Correction.** All models of client input now share a base class that refuses it, with an answer the client can read.

### Finding 4: a check that failed only sometimes

**Severity: minor. Stable order.** In the last run, a check on read receipts failed once and passed elsewhere at the same time. It guards against a
race, so it wasn't simply repeated until it passed. Twelve more runs printed what was stored. The marks were right every time. Only the *order* in the
list of readers changed, because the query didn't ask for one, and a database promises none.

**Correction.** The list is now sorted. *A test that fails sometimes is a finding, even when its cause turns out to be harmless.*

## 4. Checked, and found sound

| Question | Result |
|---|---|
| Does a database made by `main` survive the upgrade? | Yes. Its tables were created with `main`'s own code, with a duplicate membership added on purpose. All five migrations ran, a second run changed nothing, and no column was missing |
| Are secrets in the history? | No keys, tokens or `.env`. The passwords in `docker-compose.yml` are the documented local defaults |
| Known vulnerabilities in dependencies? | Two, neither reachable here. `python-jose` can confuse key types *if algorithms aren't restricted*, and we allow only HS256. `ecdsa` leaks timing when *signing* with ECDSA, which we don't do |
| Can two requests both use one refresh token? | No. Ten at once: one succeeded, on real Postgres |
| Can somebody act before logging in? | No. Five kinds of first message were tried, and nothing was stored |
| Do all messages survive crashes? | Yes. 1,048 accepted, 0 lost, in four crash scenarios |

## 5. What remains open

Accepted knowingly. The order is that of importance if this were to become a real service.

1. **Guessing passwords isn't limited.** `POST /auth/login` can be tried without end. Rate limiting covers messages only.
   *Closed since then, see [chapter 13](core-features.md#13-guessing-passwords-count-first-then-check).*
2. **`python-jose` has an open vulnerability and no fixed version.** It doesn't affect us today, but replace it, for example with PyJWT.
3. **Receipts aren't rate limited**, and each costs several database reads.
4. **Throughput fell by about a fifth**, see the [README](../README.md#what-the-features-cost).
5. **"Before" and "after" depend on clocks.** Joining is stamped by Postgres and sending by a gateway. If they differ by a second, a new member may
   miss a message, or see one too many.
6. **Real push delivery is untested**, and the Apple provider is fixed to Apple's test server (`use_sandbox=True`).
7. **No automatic checks on GitHub.** Tests run only when somebody runs them.

## 6. Effects of the merge

- **Everyone must log in again**, because older tokens name no session.
- **Clients must change.** The WebSocket token is now the first message, and `status` is gone from messages.
- **The first start changes the database.** The first migration removes duplicate memberships, since the new unique index can't be built over them. This
  can't be undone, so back up data you care about.
- **To undo the merge:** `git revert -m 1 <merge commit>`. It undoes the code, not the migrations. Those only add things, so the old code still runs.
  This was tried: the version before the twelve features ran against the migrated database, and delivered every message.

## 7. Exercises

1. Finding 1 needed two features. List the pairs among features 4 to 9 that touch *who sees a message*. For which pairs is there a test?
2. Rewrite the five paths so that forgetting a rule is *impossible* rather than unlikely. What would have to be the only way to obtain an envelope?
3. The reviewer claims that identical trees need no second test run. Under which circumstances would that be false?

**Further reading.** Michael Fagan, *Design and Code Inspections to Reduce Errors in Program Development* (1976). Bacchelli and Bird, *Expectations, Outcomes,
and Challenges of Modern Code Review* (2013).
