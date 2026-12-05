# Rules for the Codex worker

You build this project alone. A coordinator reviews your work, runs the checks, commits and pushes.

- Work only inside this repository. Do not run git commit, push, merge, rebase or branch commands.
- No personal or private data in any file, test or example: no real names, email addresses, hostnames,
  IP addresses, domains, tokens or passwords. Use example.com, 192.0.2.0/24 and made-up names.
  A privacy gate blocks commits that break this rule.
- Test and demo data is synthetic. Never ask for or look for real data.
- ./check.sh is the gate for every change: keep it green and add tests with every feature.
- Do not download or install anything. If you need a new dependency, name it in your report and stop;
  the coordinator installs it.
- Prefer the Python standard library and a few well-known dependencies. Keep the code typed and simple.
- Keep docs/STATUS.md current: done, next, blocked.
- End with a short report: what you changed, how you verified it, what is left or blocked.
