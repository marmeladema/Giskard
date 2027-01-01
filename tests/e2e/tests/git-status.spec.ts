import { test, expect } from "@playwright/test";
import {
  SCRIPTED_EDITING_SUBAGENT_FILE,
  SCRIPTED_EDITING_SUBAGENT_TRIGGER,
  SCRIPTED_REPLY,
  login,
} from "./helpers";

// The Git status line above the composer. The replay server seeds its demo workspace as a real
// repository on `main` with one modified tracked file (`src/main.rs`), one untracked file
// (`NOTES.md`) and one untracked directory (`scratch/`), so the line has a branch, a change count
// and three rows to list — see `seed_git_workspace` in `giskard-server-replay.rs`.
//
// The suite shares one stateful server, so these assertions never assume a clean slate beyond that
// seeded workspace: they identify the row under test by path and read the line's own fields.
test.describe("git status line", () => {
  test.beforeEach(async ({ page }) => {
    await login(page);
    await page.locator(".proj", { hasText: "Demo" }).locator(".project-add").click();
    await expect(page.locator("#gitLine")).toBeVisible();
  });

  test("summarises the working tree and lists its changes", async ({ page }) => {
    // Collapsed, the line answers the common questions without being opened.
    await expect(page.locator("#gitBranch")).toHaveText("main");
    await expect(page.locator("#gitLine")).toHaveClass(/\bstate-dirty\b/);
    await expect(page.locator("#gitCount")).toHaveText("3");
    await expect(page.locator("#gitLineBody")).toBeHidden();

    // It expands in place rather than into a popover.
    await page.locator("#gitLineToggle").click();
    await expect(page.locator("#gitLineToggle")).toHaveAttribute("aria-expanded", "true");
    await expect(page.locator("#gitLineBody")).toBeVisible();

    const row = page.locator('.git-file[data-git-diff="src/main.rs"]');
    await expect(row).toHaveCount(1);
    // A tracked worktree edit belongs to the unstaged side, and the row carries that side so its
    // diff matches the counts printed beside it.
    await expect(row).toHaveAttribute("data-git-side", "unstaged");
    await expect(row.locator(".git-file-name")).toHaveText("main.rs");
    await expect(row.locator(".git-file-status")).toHaveText("M");

    // The whole row is the button: clicking it opens the existing diff overlay.
    await row.click();
    await expect(page.locator("#codeOverlay")).toHaveClass(/\bopen\b/);
    await expect(page.locator("#codePath")).toHaveText("src/main.rs");
    // "Diff" leads the details line rather than the title, which a phone cuts at the start.
    await expect(page.locator("#codeMeta")).toHaveText(/^Diff · \+\d+ −\d+ · \d+ lines$/);
  });

  // The row's own figures are the control that reviews them — there is no word to press — so the
  // count has to be a button, and it has to say what it opens somewhere other than on its face.
  test("reviews the working tree from the count itself", async ({ page }) => {
    const review = page.locator("#gitReviewTree");
    await expect(review).toBeVisible();
    await expect(review).toHaveAttribute(
      "aria-label",
      "Review the working tree — 3 changed files, 1 line added, 0 removed",
    );

    await review.click();
    await expect(page.locator("#codeOverlay")).toHaveClass(/\bopen\b/);
    await expect(page.locator("#codePath")).toHaveText("Working tree");
    // Reviewing is not expanding: the figures open a diff, the branch beside them opens the list.
    await expect(page.locator("#gitLineBody")).toBeHidden();
  });

  // The row is divided into clickable sections, not a strip with buttons resting on it: every
  // control fills the row's full height, so the box it draws when hovered, focused or pressed is
  // the section itself. Left to their own content these came out at three different heights — a
  // 12px glyph, a line of digits, a select's own metrics — which read as mismatched lozenges.
  test("divides the row into full-height sections", async ({ page }) => {
    for (const width of [1280, 390]) {
      await page.setViewportSize({ width, height: 800 });
      const measured = await page.evaluate(() =>
        ["#gitReviewTree", "#gitRefresh", ".git-line-head"].map((selector) => {
          const rect = document.querySelector(selector)?.getBoundingClientRect();
          return rect ? { height: rect.height, top: rect.top } : null;
        }),
      );
      expect(measured.every(Boolean), `a control is missing at ${width}px`).toBe(true);
      const [review, refresh, row] = measured as { height: number; top: number }[];

      // Each section is the row, top and bottom, and they are the same section as each other.
      expect(review.height, `review is not full height at ${width}px`).toBe(row.height);
      expect(refresh.height, `refresh is not full height at ${width}px`).toBe(row.height);
      expect(review.top, `sections are not aligned at ${width}px`).toBe(refresh.top);
      expect(review.top, `sections do not start at the row at ${width}px`).toBe(row.top);
    }
  });

  // Dirty is not reviewable. The whole-tree diff is `git diff` plus `git diff --cached`, and neither
  // reports an untracked file — so a tree holding nothing but new files would offer a button that
  // opens an empty diff. The rule is checked directly rather than through a fixture, because the
  // suite shares one stateful workspace and committing its edits to reach this state would move the
  // counts every other test reads.
  test("offers the review control only when there is a tracked diff behind it", async ({ page }) => {
    const reviewable = (counts: Record<string, number>) =>
      page.evaluate(
        (status) =>
          (window as never as { gitHasWorkingDiff: typeof gitHasWorkingDiff }).gitHasWorkingDiff(
            status,
          ),
        { staged_count: 0, unstaged_count: 0, conflicted_count: 0, ...counts },
      );

    // The seeded tree: one modified tracked file among the untracked entries.
    expect(await reviewable({ unstaged_count: 1 })).toBe(true);
    expect(await reviewable({ staged_count: 2 })).toBe(true);
    // A conflict lives in the worktree and does show in the diff.
    expect(await reviewable({ conflicted_count: 1 })).toBe(true);
    // Untracked entries are counted as dirty by the server but are absent from both diffs.
    expect(await reviewable({})).toBe(false);
    expect(await page.evaluate(() => (window as never as { gitHasWorkingDiff: typeof gitHasWorkingDiff }).gitHasWorkingDiff(null))).toBe(false);
  });

  // The diffstat is the first segment the row sheds under width pressure, so the button holding it
  // must not be shed with it — on a phone the bare count is still the way into the diff, and it has
  // to be big enough to hit with a thumb.
  test("keeps the review control, and its target, at phone width", async ({ page }) => {
    await page.setViewportSize({ width: 390, height: 780 });
    await expect(page.locator("#gitDiffstat")).toBeHidden();

    const review = page.locator("#gitReviewTree");
    await expect(review).toBeVisible();
    await expect(review.locator("#gitCount")).toHaveText("3");
    const box = await review.boundingBox();
    expect(box).not.toBeNull();
    expect(box!.height).toBeGreaterThanOrEqual(24);
    expect(box!.width).toBeGreaterThanOrEqual(34);

    await review.click();
    await expect(page.locator("#codePath")).toHaveText("Working tree");
  });

  // The commits the branch holds that its base does not — the seeded workspace has two, on top of
  // an `origin/main` two behind it. They are a scope of their own: the row carries both counts, and
  // the commit count is a node and a number with the words in its accessible name.
  test("counts the branch's commits beside the working tree's", async ({ page }) => {
    const commits = page.locator("#gitReviewCommits");
    await expect(commits).toBeVisible();
    await expect(page.locator("#gitCommitCount")).toHaveText("2");
    await expect(commits).toHaveAttribute(
      "aria-label",
      "Review 2 commits on top of origin/main",
    );
    // The working tree's own count is untouched by it.
    await expect(page.locator("#gitCount")).toHaveText("3");

    await commits.click();
    await expect(page.locator("#codeOverlay")).toHaveClass(/\bopen\b/);
    // Three dots, not two: the title names the range so it cannot be mistaken for the working tree.
    await expect(page.locator("#codePath")).toHaveText("origin/main…HEAD");
    await expect(page.locator("#codeMeta")).toHaveText(/^2 commits · /);
  });

  // Each commit is a row that opens into its own files, and each of those opens the diff of that
  // file *in that commit* — which is what the sha in the overlay title is for. Without it a
  // commit's diff of a path and the working tree's diff of the same path are indistinguishable.
  test("lists a commit's files and opens each at that commit", async ({ page }) => {
    await page.locator("#gitLineToggle").click();
    await expect(page.locator("#gitLineBody")).toBeVisible();

    // Commits sit after the working tree, and the section names the base it counted against.
    const heading = page.locator(".git-section-title", { hasText: "Commits" });
    await expect(heading).toContainText("2");
    await expect(heading.locator(".git-section-base")).toHaveText("on top of origin/main");

    const rows = page.locator(".git-commit");
    await expect(rows).toHaveCount(2);
    // Newest first, and the sha is the one the diff endpoint will accept back.
    const newest = rows.first();
    await expect(newest.locator(".git-commit-title")).toHaveText("Document how to run the demo");
    const sha = await newest.locator(".git-commit-sha").innerText();
    expect(sha).toMatch(/^[0-9a-f]{7,}$/);

    // The row is a disclosure, not a diff: opening it lists the files, it does not open an overlay.
    await newest.locator(".git-commit-toggle").click();
    await expect(newest.locator(".git-commit-toggle")).toHaveAttribute("aria-expanded", "true");
    await expect(page.locator("#codeOverlay")).not.toHaveClass(/\bopen\b/);
    const file = newest.locator(".git-commit-body .git-file");
    await expect(file).toHaveCount(1);
    await expect(file.locator(".git-file-name")).toHaveText("README.md");
    await expect(file.locator(".git-file-status")).toHaveText("M");

    await file.click();
    await expect(page.locator("#codeOverlay")).toHaveClass(/\bopen\b/);
    // The commit goes in the details line, so a title cut on a phone keeps it.
    await expect(page.locator("#codePath")).toHaveText("README.md");
    await expect(page.locator("#codeMeta")).toHaveText(new RegExp(`^Diff at ${sha} · `));
  });

  // The figures on a commit row follow the same rule as the figures on the line: they are the
  // button, and they open the scope they count — here, the whole commit.
  test("reviews a whole commit from its figures", async ({ page }) => {
    await page.locator("#gitLineToggle").click();
    const row = page.locator(".git-commit").first();
    const sha = await row.locator(".git-commit-sha").innerText();
    const figures = row.locator(".git-review");
    await expect(figures.locator(".git-commit-files")).toHaveText("1 file");

    await figures.click();
    await expect(page.locator("#codeOverlay")).toHaveClass(/\bopen\b/);
    await expect(page.locator("#codePath")).toHaveText("Document how to run the demo");
    await expect(page.locator("#codeMeta")).toHaveText(new RegExp(`^Commit ${sha} · `));
    // A commit message is cut at its end on a phone, not at its start like a path.
    await expect(page.locator("#codePath")).not.toHaveClass(/\bpath-title\b/);
  });

  // Untracked entries are listed too, and the two kinds are not the same row: a file can be opened,
  // a collapsed directory has no single file to open.
  test("lists untracked entries and opens only the files among them", async ({ page }) => {
    // The overlay reads a file as one thread's workspace sees it, so the row waits for a thread —
    // on this draft it says so instead of doing nothing when clicked.
    await page.locator("#gitLineToggle").click();
    const draftRow = page.locator('.git-file[title^="NOTES.md"]');
    await expect(draftRow).toBeDisabled();
    await expect(draftRow).toHaveAttribute("title", /opens once this draft has a thread/);

    await page.locator("#input").fill("Turn that settles this thread's workspace");
    await page.locator("#sendBtn").click();
    await expect(page.locator("#transcript .msg.agent", { hasText: SCRIPTED_REPLY })).toBeVisible();
    await page.locator("#gitLineToggle").click();
    await expect(page.locator("#gitLineBody")).toBeVisible();

    // The collapsed directory stays inert, and says why.
    const directory = page.locator('.git-file[title^="scratch/"]');
    await expect(directory).toBeDisabled();
    await expect(directory).toHaveAttribute("title", /untracked directory/);
    await expect(page.locator('.git-file[data-git-file="scratch/"]')).toHaveCount(0);

    // The file opens the source overlay — the file itself, not a diff it has nothing to diff
    // against — and a Markdown file arrives rendered, with the source one click away.
    const file = page.locator('.git-file[data-git-file="NOTES.md"]');
    await expect(file).toHaveCount(1);
    await expect(file.locator(".git-file-status")).toHaveText("?");
    await file.click();
    await expect(page.locator("#codeOverlay")).toHaveClass(/\bopen\b/);
    await expect(page.locator("#codePath")).toHaveText("NOTES.md");
    await expect(page.locator("#codeView .code-markdown")).toHaveCount(1);
    await expect(page.locator("#codeView .diff-table")).toHaveCount(0);
    await expect(page.locator("#codeSourceToggle")).toBeVisible();
    await expect(page.locator("#codeSourceToggle")).toHaveText("Source");
  });

  // The rule the rows are built from, on the paths a working tree does not readily produce.
  test("treats only files, and only with a thread, as openable", async ({ page }) => {
    const openable = (path: string, hasThread: boolean) =>
      page.evaluate(
        ([p, t]) =>
          (window as never as { gitFileOpenable: typeof gitFileOpenable }).gitFileOpenable(
            p as string,
            t as boolean,
          ),
        [path, hasThread] as [string, boolean],
      );

    expect(await openable("NOTES.md", true)).toBe(true);
    expect(await openable("src/new/file.rs", true)).toBe(true);
    // A collapsed untracked directory is not a file.
    expect(await openable("scratch/", true)).toBe(false);
    // No thread, no workspace to read the file through.
    expect(await openable("NOTES.md", false)).toBe(false);
    expect(await openable("", true)).toBe(false);
  });

  // The diff is laid out like a source file — two gutters and one row per line — rather than as a
  // markdown code block nested inside the overlay.
  test("renders a diff as source, with a line number on each side", async ({ page }) => {
    await page.locator("#gitLineToggle").click();
    await page.locator('.git-file[data-git-diff="src/main.rs"]').click();
    await expect(page.locator("#codeOverlay")).toHaveClass(/\bopen\b/);

    // No markdown code block, and no nested box for it to sit in.
    await expect(page.locator("#codeView .code-block")).toHaveCount(0);
    await expect(page.locator("#codeView .diff-table")).toHaveCount(1);
    await expect(page.locator("#codeView .diff-line-nos")).toHaveCount(2);

    const rows = await page.evaluate(() => {
      const gutters = document.querySelectorAll("#codeView .diff-line-nos");
      const old = [...gutters[0].children].map((cell) => cell.textContent ?? "");
      const fresh = [...gutters[1].children].map((cell) => cell.textContent ?? "");
      return [...document.querySelectorAll("#codeView .diff-line")].map((line, i) => ({
        kind: (line.className.match(/diff-(add|del|hunk|meta|context)/) ?? [])[1] ?? "",
        text: line.textContent ?? "",
        old: old[i] ?? "",
        new: fresh[i] ?? "",
      }));
    });

    // Every line has a row, and the three columns stay in step.
    expect(rows.length).toBeGreaterThan(4);
    // The file header carries no line number on either side.
    expect(rows[0]).toMatchObject({ kind: "meta", old: "", new: "" });
    expect(rows.some((r) => r.kind === "hunk" && r.old === "" && r.new === "")).toBe(true);

    // The seed adds one line to a three-line file, so the two sides diverge after it:
    //
    //   1  1   fn main() {
    //   2  2       println!("hello from demo");
    //      3   +   println!("edited for status");
    //   3  4   }
    //
    // The line after the addition is the assertion that matters — old 3 against new 4 is what
    // shows the gutters counting independently rather than one number printed twice.
    const addedAt = rows.findIndex((r) => r.kind === "add");
    expect(addedAt, "the seeded workspace has an added line").toBeGreaterThan(0);
    expect(rows[addedAt].text.startsWith("+")).toBe(true);
    expect(rows[addedAt]).toMatchObject({ old: "", new: "3" });

    const after = rows[addedAt + 1];
    expect(after).toMatchObject({ kind: "context", old: "3", new: "4" });

    // And before it, the sides agree.
    expect(rows[addedAt - 1]).toMatchObject({ kind: "context", old: "2", new: "2" });
  });

  // The same overlay renders the diffs on transcript file-change rows, and those come from the
  // agent rather than from `git`: the Codex adapter passes through a bare hunk with no `diff --git`
  // header at all. The replay harness emits no file-change items, so the renderer is driven
  // directly with the shapes that path produces.
  test("renders an agent's headerless diff", async ({ page }) => {
    const render = async (diff: string) => {
      await page.evaluate((d) => openDiffOverlay("agent.rs", d), diff);
      return page.evaluate(() => {
        const gutters = document.querySelectorAll("#codeView .diff-line-nos");
        const old = [...gutters[0].children].map((c) => c.textContent ?? "");
        const fresh = [...gutters[1].children].map((c) => c.textContent ?? "");
        return [...document.querySelectorAll("#codeView .diff-line")].map((line, i) => ({
          kind: (line.className.match(/diff-(add|del|hunk|meta|context)/) ?? [])[1] ?? "",
          old: old[i] ?? "",
          new: fresh[i] ?? "",
        }));
      });
    };

    // What the Codex adapter actually sends: a hunk header and nothing above it.
    expect(await render("@@ -1 +1 @@\n-old\n+new")).toEqual([
      { kind: "hunk", old: "", new: "" },
      { kind: "del", old: "1", new: "" },
      { kind: "add", old: "", new: "1" },
    ]);

    // Several hunks, each restarting both counters from its own header.
    const multi = await render("@@ -1,2 +1,2 @@\n ctx\n-gone\n+added\n@@ -20,2 +21,2 @@\n ctx2\n-x\n+y");
    expect(multi[5]).toEqual({ kind: "context", old: "20", new: "21" });
    expect(multi[7]).toEqual({ kind: "add", old: "", new: "22" });

    // What the Claude Code adapter sends for a sub-agent's edit: a header without ranges, so no line
    // is numbered, and a removed `-- comment` is a removal rather than a `---` file header.
    expect(await render("@@ line numbers not reported @@\n ctx\n--- old comment\n+-- new comment\n ctx2")).toEqual([
      { kind: "hunk", old: "", new: "" },
      { kind: "context", old: "", new: "" },
      { kind: "del", old: "", new: "" },
      { kind: "add", old: "", new: "" },
      { kind: "context", old: "", new: "" },
    ]);

    // With no header there is nothing to count from, but the markers still say what changed —
    // greying the whole thing out would be worse than the code block this replaced.
    expect(await render("-just a removal\n+just an addition")).toEqual([
      { kind: "del", old: "", new: "" },
      { kind: "add", old: "", new: "" },
    ]);

    // `---` and `+++` in a file header stay filenames rather than becoming changes.
    const headed = await render("diff --git a/x b/x\n--- a/x\n+++ b/x\n@@ -1 +1 @@\n+x");
    expect(headed.slice(0, 3).map((r) => r.kind)).toEqual(["meta", "meta", "meta"]);
  });

  // `git diff` on a conflicted path returns a combined diff: `@@@` with one range per parent, and
  // one marker column per parent. Read as a plain diff, a line brought in by one side (` +MAIN`)
  // looks like context while a conflict marker (`++=======`) looks like an addition.
  test("reads a combined diff from a conflicted path", async ({ page }) => {
    const rows = await page.evaluate(() => {
      openDiffOverlay(
        "f.txt",
        "diff --cc f.txt\n@@@ -1,3 -1,3 +1,7 @@@\n  a\n++<<<<<<< HEAD\n +MAIN\n++=======\n+ SIDE\n++>>>>>>> side\n  c\n",
      );
      const gutters = document.querySelectorAll("#codeView .diff-line-nos");
      const old = [...gutters[0].children].map((c) => c.textContent ?? "");
      const fresh = [...gutters[1].children].map((c) => c.textContent ?? "");
      return [...document.querySelectorAll("#codeView .diff-line")].map((line, i) => ({
        kind: (line.className.match(/diff-(add|del|hunk|meta|context)/) ?? [])[1] ?? "",
        old: old[i] ?? "",
        new: fresh[i] ?? "",
      }));
    });

    expect(rows[1].kind, "the `@@@` header is a hunk header").toBe("hunk");
    // The line one side contributed is an addition, not context.
    expect(rows[4]).toMatchObject({ kind: "add", new: "3" });
    // Numbering follows the result range (`+1,7`); with two parents there is no single old side.
    expect(rows.map((r) => r.new).filter(Boolean)).toEqual(["1", "2", "3", "4", "5", "6", "7"]);
    expect(rows.every((r) => r.old === "")).toBe(true);
  });

  // A long line scrolls sideways under the line numbers rather than taking them with it: the
  // gutters are sticky, and the table is as wide as the widest line so they stay pinned however far
  // it scrolls — a viewport-wide table would let them go after one screen width.
  test("keeps the line numbers pinned while a long line scrolls sideways", async ({ page }) => {
    const long = "x".repeat(4000);
    const measure = () =>
      page.evaluate(() => {
        const view = document.getElementById("codeView")!;
        view.scrollLeft = view.scrollWidth;
        const left = view.getBoundingClientRect().left + view.clientLeft;
        return {
          scrolled: view.scrollLeft,
          gutters: [...view.querySelectorAll<HTMLElement>(".code-line-nos")].map((g) => {
            const r = g.getBoundingClientRect();
            return { left: r.left - left, right: r.right - left };
          }),
        };
      });

    await page.evaluate((l) => openDiffOverlay("long.rs", `@@ -1 +1 @@\n-${l}\n+${l}`), long);
    await expect(page.locator("#codeOverlay")).toHaveClass(/\bopen\b/);
    const diff = await measure();
    expect(diff.scrolled, "the long line overflows the view").toBeGreaterThan(2000);
    expect(diff.gutters).toHaveLength(2);
    expect(diff.gutters[0].left).toBeCloseTo(0, 0);
    // The new-side gutter stays beside the old-side one, not stacked on top of it.
    expect(diff.gutters[1].left).toBeCloseTo(diff.gutters[0].right, 0);

    // Another diff opens at the left edge, not at the sideways scroll the last one was left at.
    await page.evaluate((l) => openDiffOverlay("other.rs", `@@ -1 +1 @@\n-${l}\n+${l}`), long);
    expect(await page.evaluate(() => document.getElementById("codeView")!.scrollLeft)).toBe(0);

    // The file view, rendered into the overlay as openCodeOverlay leaves it: open, no diff.
    await page.evaluate((l) => {
      closeCodeOverlay();
      document.getElementById("codeOverlay")!.classList.add("open");
      renderCodeHtml({ total_lines: 2, html: `<pre>short\n${l}</pre>` }, null);
    }, long);
    const file = await measure();
    expect(file.scrolled).toBeGreaterThan(2000);
    expect(file.gutters).toHaveLength(1);
    expect(file.gutters[0].left).toBeCloseTo(0, 0);
  });

  // The gutters are kept narrow so a phone keeps room for the code: 4px either side of each
  // column of numbers, a faded hairline after each column instead of wider padding, and 6px before
  // the code. A column is as wide as its widest number, so that is the only width it adds.
  test("keeps the line-number gutters narrow, separated by hairlines", async ({ page }) => {
    const layout = () =>
      page.evaluate(() => {
        const view = document.getElementById("codeView")!;
        const gutters = [...view.querySelectorAll<HTMLElement>(".code-line-nos")];
        const digit = (() => {
          const probe = document.createElement("span");
          probe.textContent = "0000000000";
          gutters[0].append(probe);
          const w = probe.getBoundingClientRect().width / 10;
          probe.remove();
          return w;
        })();
        const code = view.querySelector<HTMLElement>(".diff-line, .code-source pre")!;
        const codeStyle = getComputedStyle(code);
        return {
          digit,
          gutters: gutters.map((g) => {
            const cs = getComputedStyle(g);
            return {
              width: g.getBoundingClientRect().width,
              padding: [cs.paddingLeft, cs.paddingRight],
              rule: [cs.borderRightWidth, cs.borderRightColor],
            };
          }),
          codeGap: code.getBoundingClientRect().left + parseFloat(codeStyle.paddingLeft) -
            gutters[gutters.length - 1].getBoundingClientRect().right,
        };
      });
    const hairline = ["1px", "rgba(255, 255, 255, 0.07)"];

    // Four-digit numbers on one side, three on the other.
    await page.evaluate(() =>
      openDiffOverlay("wide.rs", "@@ -998,2 +1000,2 @@\n-old\n+new\n context"));
    const diff = await layout();
    expect(diff.gutters).toHaveLength(2);
    for (const g of diff.gutters) {
      expect(g.padding).toEqual(["4px", "4px"]);
      expect(g.rule).toEqual(hairline);
    }
    expect(diff.gutters[0].width).toBeCloseTo(3 * diff.digit + 9, 0);
    expect(diff.gutters[1].width).toBeCloseTo(4 * diff.digit + 9, 0);
    expect(diff.codeGap).toBeCloseTo(6, 0);

    // A short file: the column is never narrower than two digits, so a one-digit file still has
    // room around its numbers.
    await page.evaluate(() => {
      closeCodeOverlay();
      document.getElementById("codeOverlay")!.classList.add("open");
      renderCodeHtml({ total_lines: 3, html: "<pre>a\nb\nc</pre>" }, null);
    });
    const file = await layout();
    expect(file.gutters).toHaveLength(1);
    expect(file.gutters[0].padding).toEqual(["4px", "4px"]);
    expect(file.gutters[0].rule).toEqual(hairline);
    expect(file.gutters[0].width).toBeCloseTo(2 * file.digit + 9, 0);
    expect(file.codeGap).toBeCloseTo(6, 0);
  });

  // A regenerated lockfile can run to six figures, and three DOM nodes per line would block the
  // tab. The rows are capped and the shortfall stated; the copy still carries the whole patch.
  test("caps a very large diff without losing it", async ({ page }) => {
    const total = 60_000;
    const result = await page.evaluate((n) => {
      const body = Array.from({ length: n }, (_, i) => (i % 2 ? "+" : "-") + "line " + i);
      const diff = ["diff --git a/big b/big", `@@ -1,${n} +1,${n} @@`, ...body].join("\n");
      openDiffOverlay("big", diff);
      const lines = [...document.querySelectorAll("#codeView .diff-line")];
      return {
        rendered: lines.length,
        last: lines[lines.length - 1].textContent ?? "",
        copiedLines: (state.diffOverlayText ?? "").split("\n").length,
      };
    }, total);

    expect(result.rendered).toBeLessThan(total);
    expect(result.last).toContain("more lines not shown");
    // Nothing is lost — only what is drawn is bounded.
    expect(result.copiedLines).toBe(total + 2);
  });

  test("offers the raw diff for copying", async ({ page }) => {
    await expect(page.locator("#codeCopyDiff")).toBeHidden();
    await page.locator("#gitLineToggle").click();
    await page.locator('.git-file[data-git-diff="src/main.rs"]').click();
    await expect(page.locator("#codeCopyDiff")).toBeVisible();

    // The rendered rows are separate cells, so the button hands back what git produced rather than
    // whatever a manual selection would drag in.
    // `state` is a top-level `let`, so it lives in script scope rather than on `window`.
    const copied = await page.evaluate(() => state.diffOverlayText);
    expect(copied).toContain("diff --git");
    expect(copied).toContain("+");

    // It belongs to the diff view only.
    await page.locator("#codeClose").click();
    await expect(page.locator("#codeCopyDiff")).toBeHidden();
  });

  // The overlay is shared, so a view that takes it over has to hand back what the previous one
  // put there — including when the takeover happens without closing first.
  test("drops the diff state when a source file takes over the overlay", async ({ page }) => {
    // A source view is read as a thread sees the file, so this takeover needs a real thread — the
    // diff beneath it does not, which is exactly why the two can meet in one overlay.
    await page.locator("#input").fill("Open a source file over a diff");
    await page.locator("#sendBtn").click();
    await expect(
      page.locator("#transcript .msg.agent", { hasText: SCRIPTED_REPLY }),
    ).toBeVisible();

    await page.locator("#gitLineToggle").click();
    await page.locator('.git-file[data-git-diff="src/main.rs"]').click();
    await expect(page.locator("#codeCopyDiff")).toBeVisible();

    // Straight from the diff into a source file, with the overlay still open.
    let releaseHighlight: (() => void) | undefined;
    const highlightMayContinue = new Promise<void>(resolve => { releaseHighlight = resolve; });
    await page.route("**/highlight?path=src%2Fmain.rs", async route => {
      await highlightMayContinue;
      await route.continue();
    });
    await page.evaluate(() => { void openCodeOverlay("src/main.rs"); });
    await expect(page.locator("#codeCopyDiff")).toBeHidden();
    await expect.poll(() => page.evaluate(() => state.diffOverlayText)).toBeNull();
    await expect(page.locator("#codeView")).toHaveText("Loading source…");
    await expect(page.locator("#codeDownload")).toBeEnabled();
    releaseHighlight?.();
    // And the view really is the source one now, not the diff left behind.
    await expect(page.locator("#codeView .diff-table")).toHaveCount(0);
    await expect(page.locator("#codeView")).toContainText("fn main");
    await expect(page.locator("#codeDownload")).toBeEnabled();
  });

  test("says so when the clipboard refuses the diff", async ({ page }) => {
    await page.locator("#gitLineToggle").click();
    await page.locator('.git-file[data-git-diff="src/main.rs"]').click();
    await expect(page.locator("#codeCopyDiff")).toBeVisible();

    // `copyToClipboard` is a function declaration, so it is replaceable on `window`; the fallback
    // path it wraps can fail for real when the app is served over plain HTTP.
    await page.evaluate(() => {
      (window as never as { copyToClipboard: () => Promise<boolean> }).copyToClipboard =
        async () => false;
    });
    await page.locator("#codeCopyDiff").click();
    await expect(page.locator("#codeCopyDiff")).toHaveText("Copy failed");

    // The label goes back so the button is usable again rather than stuck on the error.
    await expect(page.locator("#codeCopyDiff")).toHaveText("Copy", { timeout: 5_000 });
  });

  test("re-rendering an unchanged list keeps its rows", async ({ page }) => {
    await page.locator("#gitLineToggle").click();
    await expect(page.locator("#gitLineBody")).toBeVisible();

    // The list is rebuilt from a string, so an unchanged refresh must leave the existing nodes in
    // place — rebuilding one would discard the reader's scroll position in it.
    await page.locator(".git-file").first().evaluate((node) => {
      (node as HTMLElement & { _marker?: string })._marker = "kept";
    });
    await page.locator("#gitRefresh").click();
    await expect
      .poll(async () =>
        page.locator(".git-file").first().evaluate(
          (node) => (node as HTMLElement & { _marker?: string })._marker ?? null,
        ),
      )
      .toBe("kept");
  });

  // The line has one flexible item and a branch name nobody controls, so the shortening rule is
  // what keeps the two from fighting. Exercised directly: it is a pure function, and driving it
  // through real viewports would only test the width tiers around it.
  test("shortens branch names by shedding the prefix before the tail", async ({ page }) => {
    const shorten = (name: string, budget: number) =>
      page.evaluate(
        ([n, b]) => {
          const parts = (window as never as { gitBranchParts: typeof gitBranchParts })
            .gitBranchParts(n as string, b as number);
          return parts.prefix + parts.tail;
        },
        [name, budget] as const,
      );

    // Fits: the prefix is kept whole, only dimmed.
    expect(await shorten("feature/git-project-status-ui", 60)).toBe("feature/git-project-status-ui");
    // Too long, but the identifying tail still fits: the prefix goes first.
    expect(await shorten("dependabot/cargo/tokio-1.42.0-security-backport", 34)).toBe(
      "…/tokio-1.42.0-security-backport",
    );
    // Tail alone is too long: it is cut from the head, never the end.
    expect(await shorten("claude/git-info-ui-design-54ikod", 22)).toBe("…info-ui-design-54ikod");
    // A name clipped to a few characters is worse than none, so the tail stops shrinking at a
    // ten-character floor however small the budget gets.
    expect(await shorten("feature/a-very-long-single-branch-name", 4)).toBe("…ranch-name");
    expect(await shorten("feature/a-very-long-single-branch-name", 1)).toBe("…ranch-name");
    // No prefix to shed.
    expect(await shorten("main", 60)).toBe("main");
  });

  // The working tree changes while the agent works, so a line that only reflects the moment the
  // thread was opened is decoration. A finished turn has to refresh it — and once, however many
  // files the turn touched.
  test("refreshes itself when a turn finishes", async ({ page }) => {
    // Two things make the first send the wrong turn to measure: opening a thread loads status by
    // itself, and creating a thread starts its turn over HTTP before the socket is attached, so
    // the completion never reaches the client. Create the thread, re-open it from the sidebar so
    // the socket is live, and measure the turn after that.
    await page.locator("#input").fill("First turn, which creates the thread");
    await page.locator("#sendBtn").click();
    await expect(page.locator("#transcript .msg.agent", { hasText: SCRIPTED_REPLY })).toBeVisible();

    await page.locator(".thread").first().click();
    await expect(page.locator("#gitLine")).toBeVisible();
    await expect(page.locator("#sendBtn")).toBeVisible();
    await page.waitForTimeout(3_000); // let the thread-open load and the socket-open one settle

    let statusRequests = 0;
    page.on("request", (request) => {
      if (request.url().includes("/git/status")) statusRequests += 1;
    });

    await page.locator("#input").fill("Second turn, in a thread that is already open");
    await page.locator("#sendBtn").click();
    await expect(
      page.locator("#transcript .msg.agent", { hasText: SCRIPTED_REPLY }),
    ).toHaveCount(2);

    await expect.poll(() => statusRequests, { timeout: 10_000 }).toBeGreaterThan(0);
    // `expect.poll` returns on the first request, so a second one arriving a moment later would go
    // unseen — wait past a debounce window before pinning the count.
    await page.waitForTimeout(2_000);
    expect(statusRequests).toBe(1);
  });

  // Opening a thread reads the status before its socket can hear of changes, so a change made in
  // between is caught by one more read once the socket is open.
  test("reads once more when the thread's socket opens", async ({ page }) => {
    let statusRequests = 0;
    page.on("request", (request) => {
      if (/\/git\/status\?thread_id=/.test(request.url())) statusRequests += 1;
    });
    await page.locator("#input").fill("Thread whose socket opens after its first status read");
    await page.locator("#sendBtn").click();
    await expect(page.locator("#transcript .msg.agent", { hasText: SCRIPTED_REPLY })).toBeVisible();
    await expect.poll(() => statusRequests, { timeout: 10_000 }).toBeGreaterThanOrEqual(2);
  });

  // The turn above triggers a single refresh, so it cannot show that several triggers coalesce.
  // A turn that edits twenty files fires the scheduler twenty times, and that is the case the
  // debounce exists for, so it is driven directly.
  test("coalesces a burst of refreshes into one request", async ({ page }) => {
    let statusRequests = 0;
    page.on("request", (request) => {
      if (request.url().includes("/git/status")) statusRequests += 1;
    });

    await page.evaluate(() => {
      const schedule = (window as never as { scheduleGitRefresh: () => void }).scheduleGitRefresh;
      for (let i = 0; i < 20; i += 1) schedule();
    });
    await expect.poll(() => statusRequests, { timeout: 10_000 }).toBeGreaterThan(0);
    await page.waitForTimeout(2_000);
    expect(statusRequests).toBe(1);
  });

  // An agent running one command after another announces a change more often than the refresh
  // delay. The refreshes must keep coming, and not once per change.
  test("keeps refreshing under a steady stream of changes", async ({ page }) => {
    let statusRequests = 0;
    page.on("request", (request) => {
      if (request.url().includes("/git/status")) statusRequests += 1;
    });

    await page.evaluate(async () => {
      const schedule = (window as never as { scheduleGitRefresh: () => void }).scheduleGitRefresh;
      for (let i = 0; i < 20; i += 1) {
        schedule();
        await new Promise((resolve) => setTimeout(resolve, 200));
      }
    });
    // Four seconds of changes, 0.2 s apart: a refresh about every 1.2 s.
    expect(statusRequests).toBeGreaterThanOrEqual(2);
    expect(statusRequests).toBeLessThanOrEqual(4);
  });

  // A change announced while the status is being read may have missed that read.
  test("reads again after a change that arrives during a read", async ({ page }) => {
    let statusRequests = 0;
    let release = () => {};
    const held = new Promise<void>((resolve) => { release = resolve; });
    await page.route("**/git/status*", async (route) => {
      statusRequests += 1;
      if (statusRequests === 1) await held;
      await route.continue();
    });

    await page.locator("#gitRefresh").click();
    await expect.poll(() => statusRequests).toBe(1);
    await page.evaluate(() => {
      const schedule = (window as never as { scheduleGitRefresh: () => void }).scheduleGitRefresh;
      for (let i = 0; i < 5; i += 1) schedule();
    });
    await page.waitForTimeout(2_000);
    expect(statusRequests, "reads never overlap").toBe(1);

    release();
    await expect.poll(() => statusRequests, { timeout: 10_000 }).toBe(2);
    await page.waitForTimeout(2_000);
    expect(statusRequests).toBe(2);
  });

  test("ignores a change in a workspace that is not on screen", async ({ page }) => {
    let statusRequests = 0;
    page.on("request", (request) => {
      if (request.url().includes("/git/status")) statusRequests += 1;
    });
    const announce = (message: Record<string, string>) =>
      page.evaluate((extra) => {
        handleServer(
          { type: "git_workspace_changed", project_id: state.projectId, ...extra },
          null,
        );
      }, message);

    // The draft on screen reads the project's checkout.
    await announce({ worktree_thread_id: "01JAAAAAAAAAAAAAAAAAAAAAAA" });
    await announce({ project_id: "01JAAAAAAAAAAAAAAAAAAAAAAA" });
    await page.waitForTimeout(2_000);
    expect(statusRequests).toBe(0);

    await announce({});
    await expect.poll(() => statusRequests, { timeout: 10_000 }).toBe(1);
  });

  // A sub-agent works in its parent's workspace, but its events never reach a browser showing the
  // parent. In a worktree of its own, so the file it leaves behind is not in the shared workspace
  // the other tests count changes in.
  test("follows a sub-agent's edits while the parent is on screen", async ({ page }) => {
    test.slow();
    await page.locator("#gitStrategySel").selectOption("worktree");
    await page.locator("#input").fill(SCRIPTED_EDITING_SUBAGENT_TRIGGER);
    await page.locator("#sendBtn").click();
    await expect(
      page.locator("#transcript .msg.activity", { hasText: "Sub-agent running" }),
    ).toBeVisible();
    await expect(page.locator("#gitLine")).toBeVisible();

    // A clean tree has nothing to expand, which is how the line shows the new worktree is clean.
    const toggle = page.locator("#gitLineToggle");
    await expect(toggle).toBeDisabled();
    await expect(toggle).toBeEnabled({ timeout: 15_000 });
    // The edit showed during the sub-agent's turn, not because the turn ended.
    const busy = await page.evaluate(() =>
      [...state.threadActivity.values()].some((activity) => activity.active_turn),
    );
    expect(busy, "the sub-agent is still working").toBe(true);

    await toggle.click();
    await expect(
      page.locator(".git-file", { hasText: SCRIPTED_EDITING_SUBAGENT_FILE }),
    ).toBeVisible();
  });

  // The line sits between the transcript and the composer, and has to read as its own band rather
  // than as part of either. That means a rule on each boundary — including below the file list when
  // it is open, which is the edge that is easy to lose.
  test("keeps a separator on every edge, collapsed and expanded", async ({ page }) => {
    const borderTop = (selector: string) =>
      page.locator(selector).evaluate((node) => getComputedStyle(node).borderTopWidth);

    expect(await borderTop("#gitLine")).toBe("1px");
    expect(await borderTop("#composer")).toBe("1px");

    await page.locator("#gitLineToggle").click();
    await expect(page.locator("#gitLineBody")).toBeVisible();
    // Head from list, and list from composer.
    expect(await borderTop("#gitLineBody")).toBe("1px");
    expect(await borderTop("#composer")).toBe("1px");
  });

  // The branch glyph carries the appearance theme's accent, so it belongs to the theme rather than
  // being another grey mark in the row.
  test("tints the branch glyph with the theme accent", async ({ page }) => {
    const iconColor = async (theme: string) => {
      await page.evaluate((t) => document.documentElement.setAttribute("data-appearance", t), theme);
      return page.locator("#gitIcon").evaluate((node) => getComputedStyle(node).color);
    };
    const accent = async () =>
      page.evaluate(() =>
        getComputedStyle(document.documentElement).getPropertyValue("--accent").trim(),
      );

    for (const theme of ["ide", "bubbles", "terminal"]) {
      const [color, themeAccent] = [await iconColor(theme), await accent()];
      expect(themeAccent).not.toBe("");
      // Compare through a canvas-free parse: the computed colour is rgb(), the token is a hex.
      const expected = await page.evaluate((hex) => {
        const probe = document.createElement("span");
        probe.style.color = hex;
        document.body.append(probe);
        const value = getComputedStyle(probe).color;
        probe.remove();
        return value;
      }, themeAccent);
      expect(color, `branch glyph should match the ${theme} accent`).toBe(expected);
    }
  });

  // An untracked directory is reported collapsed, with a trailing slash. Its own name is what the
  // reader is looking for, so it has to end up in the bold segment rather than leaving the row
  // dimmed with an empty filename.
  test("renders a collapsed untracked directory as its own name", async ({ page }) => {
    const parts = (path: string) =>
      page.evaluate(
        (p) => {
          const html = (window as never as { renderGitPath: typeof renderGitPath }).renderGitPath(p);
          const host = document.createElement("div");
          host.innerHTML = html;
          return {
            dir: host.querySelector(".git-file-dir")?.textContent ?? "",
            name: host.querySelector(".git-file-name")?.textContent ?? "",
          };
        },
        path,
      );

    expect(await parts("node_modules/")).toEqual({ dir: "", name: "node_modules/" });
    expect(await parts("crates/giskard-server/target/")).toEqual({
      dir: "crates/giskard-server/",
      name: "target/",
    });
    // Ordinary files are unaffected: directory dimmed, basename bold.
    expect(await parts("src/main.rs")).toEqual({ dir: "src/", name: "main.rs" });
    expect(await parts("README.md")).toEqual({ dir: "", name: "README.md" });
  });
});

declare function gitBranchParts(name: string, budget: number): { prefix: string; tail: string };
declare function renderGitPath(path: string): string;
declare function gitFileOpenable(path: string, hasThread: boolean): boolean;
declare const state: { diffOverlayText: string | null };
declare function openDiffOverlay(path: string, diff: string): void;
declare function openCodeOverlay(path: string, line?: number): Promise<void>;
declare function closeCodeOverlay(): void;
declare function renderCodeHtml(res: { total_lines: number; html: string }, line: number | null): void;
