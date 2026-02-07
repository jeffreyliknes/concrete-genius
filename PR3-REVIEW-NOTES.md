# PR #3 – Review notes (IT + adrian-ConcreteGenius, Ryan-ConcreteGenius)

Feedback to address before or after merge.

---

## 1. Image optimization
- Images are too heavy (e.g. one mentioned as **8MB**).
- Optimize/compress images for faster loading.



*From PR #3 – Replace site with new Astro rebuild*

---

## IT notes (njlaw)
- Keep `.husky/commit-msg`.
- Keep `.husky/pre-commit`.
- In `astro.config.mjs`: confirm whether the deployment URL should be hard-coded.
- Keep `commitlint.config.js`.
- Keep `LICENSE.txt`.
- Keep `license` field in `package.json` (`"SEE LICENSE IN LICENSE.txt"`).
- Keep `"private": true` in `package.json`.
- Keep husky configuration enabled in `package.json` (e.g. `"prepare": "husky"`).
- Keep `@commitlint/cli`, `@commitlint/config-conventional`, and `husky` in `package.json`.
- Keep `pnpm-workspace.yaml`.
