//! Server-side Markdown rendering for agent messages (spec §11.2).
//!
//! Agents emit GitHub-flavored Markdown; the browser shows it rendered. Rendering happens here,
//! in Rust, for two reasons: it keeps the security-sensitive HTML generation off the client, and
//! it lets us reuse the same path [`linkify_text`](crate::linkify::linkify_text) pass that already
//! powers clickable file links.
//!
//! ## Safety
//!
//! The output is treated as trusted HTML by the client (`innerHTML`), so this module must never
//! emit anything the agent could weaponize:
//!
//! - every text run is HTML-escaped;
//! - raw HTML in the source (`Event::Html` / `Event::InlineHtml`) is **escaped to inert text**,
//!   never passed through;
//! - link/image URLs are checked against a scheme allowlist (`http`/`https`/`mailto`); anything
//!   else renders as plain text with no `href`;
//! - detected file paths become `<button class="path-link">` elements — the same affordance
//!   the client already wires up — instead of navigable links;
//! - bare `http://` and `https://` URLs in prose become links (GFM's "extended autolinks", which
//!   `pulldown-cmark` does not implement; its `www.` form is deliberately left out). Text inside a
//!   Markdown link that renders as an `<a>` is never linkified again, so links and buttons never
//!   nest.
//!
//! Rendering never interprets Markdown inside code spans or fenced code blocks (no linkify, no
//! emphasis): code is shown verbatim.

use std::sync::LazyLock;

use pulldown_cmark::{CodeBlockKind, Event, HeadingLevel, Options, Parser, Tag, TextMergeStream};
use regex::Regex;

use crate::file_scope::FileScope;
use crate::highlight::highlight_snippet;
use crate::linkify::linkify_text;

/// Render agent Markdown `text` to sanitized HTML, wrapping the paths that resolve in `scope` in
/// `.path-link` buttons.
pub fn render_markdown(text: &str, scope: &FileScope) -> String {
    let options =
        Options::ENABLE_TABLES | Options::ENABLE_STRIKETHROUGH | Options::ENABLE_TASKLISTS;
    // The parser may hand one prose run over as several adjacent `Text` events (it splits at
    // characters that could open emphasis, such as `_`); merging them keeps a URL or path in one
    // piece for detection.
    let parser = TextMergeStream::new(Parser::new_ext(text, options));

    let mut out = String::with_capacity(text.len() + text.len() / 2);
    // One frame per open tag; every `Event::End` pops exactly one. Keeping the close string on the
    // stack means we never have to interpret the (version-sensitive) payload of `TagEnd`, so the
    // output stays balanced regardless of which tags we special-case.
    let mut stack: Vec<Frame> = Vec::new();
    let mut in_table_head = false;
    // Number of open Markdown links: their text is already a link, so it is escaped, not linkified.
    let mut link_depth = 0usize;
    let mut code_block: Option<ActiveCodeBlock> = None;

    for event in parser {
        match event {
            Event::Start(tag) => {
                if let Tag::CodeBlock(kind) = tag {
                    code_block = Some(ActiveCodeBlock::new(kind));
                    continue;
                }
                let frame = open_tag(&mut out, tag, in_table_head);
                if frame.opens_table_head {
                    in_table_head = true;
                }
                if frame.is_link {
                    link_depth += 1;
                }
                stack.push(frame);
            }
            Event::End(_) => {
                if let Some(block) = code_block.take() {
                    push_code_block(&mut out, block);
                    continue;
                }
                if let Some(frame) = stack.pop() {
                    out.push_str(&frame.close);
                    if frame.closes_table_head {
                        in_table_head = false;
                    }
                    if frame.is_link {
                        link_depth -= 1;
                    }
                }
            }
            Event::Text(t) => {
                if let Some(block) = &mut code_block {
                    block.source.push_str(&t);
                } else if link_depth > 0 {
                    push_escaped(&mut out, &t);
                } else {
                    push_linkified(&mut out, &t, scope);
                }
            }
            // Inline code is literal: escape, never linkify.
            Event::Code(t) => {
                if let Some(block) = &mut code_block {
                    block.source.push_str(&t);
                } else {
                    out.push_str("<code>");
                    push_escaped(&mut out, &t);
                    out.push_str("</code>");
                }
            }
            // Raw HTML is rendered as inert, escaped text — never passed through. Math (only
            // emitted with `ENABLE_MATH`, which we do not set) is likewise shown verbatim.
            Event::Html(t)
            | Event::InlineHtml(t)
            | Event::InlineMath(t)
            | Event::DisplayMath(t) => {
                if let Some(block) = &mut code_block {
                    block.source.push_str(&t);
                } else {
                    push_escaped(&mut out, &t);
                }
            }
            Event::SoftBreak => {
                if let Some(block) = &mut code_block {
                    block.source.push('\n');
                } else {
                    out.push('\n');
                }
            }
            Event::HardBreak => {
                if let Some(block) = &mut code_block {
                    block.source.push('\n');
                } else {
                    out.push_str("<br>");
                }
            }
            Event::Rule => out.push_str("<hr>"),
            Event::TaskListMarker(checked) => {
                out.push_str(if checked {
                    "<input type=\"checkbox\" checked disabled> "
                } else {
                    "<input type=\"checkbox\" disabled> "
                });
            }
            // Footnotes are not enabled; ignore any stray references.
            Event::FootnoteReference(_) => {}
        }
    }

    // Defensively render anything left open (malformed/truncated input).
    if let Some(block) = code_block.take() {
        push_code_block(&mut out, block);
    }

    // Defensively close anything left open (malformed/truncated input).
    while let Some(frame) = stack.pop() {
        out.push_str(&frame.close);
    }

    out
}

struct Frame {
    close: String,
    opens_table_head: bool,
    closes_table_head: bool,
    /// Opened by a Markdown link that emitted an `<a>`, whose text must not be linkified again.
    is_link: bool,
}

impl Frame {
    fn new(close: impl Into<String>) -> Self {
        Self {
            close: close.into(),
            opens_table_head: false,
            closes_table_head: false,
            is_link: false,
        }
    }

    fn link(close: impl Into<String>) -> Self {
        Self {
            is_link: true,
            ..Self::new(close)
        }
    }
}

fn open_tag(out: &mut String, tag: Tag, in_table_head: bool) -> Frame {
    match tag {
        Tag::Paragraph => {
            out.push_str("<p>");
            Frame::new("</p>")
        }
        Tag::Heading { level, .. } => {
            let n = heading_number(level);
            out.push_str(&format!("<h{n}>"));
            Frame::new(format!("</h{n}>"))
        }
        Tag::BlockQuote(_) => {
            out.push_str("<blockquote>");
            Frame::new("</blockquote>")
        }
        Tag::List(Some(start)) => {
            if start == 1 {
                out.push_str("<ol>");
            } else {
                out.push_str(&format!("<ol start=\"{start}\">"));
            }
            Frame::new("</ol>")
        }
        Tag::List(None) => {
            out.push_str("<ul>");
            Frame::new("</ul>")
        }
        Tag::Item => {
            out.push_str("<li>");
            Frame::new("</li>")
        }
        Tag::Emphasis => {
            out.push_str("<em>");
            Frame::new("</em>")
        }
        Tag::Strong => {
            out.push_str("<strong>");
            Frame::new("</strong>")
        }
        Tag::Strikethrough => {
            out.push_str("<del>");
            Frame::new("</del>")
        }
        Tag::Link { dest_url, .. } => match safe_href(&dest_url) {
            Some(href) => {
                out.push_str(&format!(
                    "<a href=\"{}\" target=\"_blank\" rel=\"noopener noreferrer\">",
                    escape_attr(&href)
                ));
                Frame::link("</a>")
            }
            // Disallowed scheme (including relative targets such as `[src/lib.rs](src/lib.rs)`):
            // render the link text as plain inline content. No `<a>` is emitted, so the text is
            // linkified like any other prose and can still become a path button.
            None => Frame::new(""),
        },
        // Images are not fetched (they would defeat the point of rendering server-side and open a
        // request-forgery surface); render the alt text inline instead, linkified as prose unless
        // an enclosing link already suppresses that.
        Tag::Image { .. } => Frame::new(""),
        Tag::Table(_) => {
            out.push_str("<table>");
            Frame::new("</tbody></table>")
        }
        Tag::TableHead => {
            out.push_str("<thead><tr>");
            let mut frame = Frame::new("</tr></thead><tbody>");
            frame.opens_table_head = true;
            frame.closes_table_head = true;
            frame
        }
        Tag::TableRow => {
            out.push_str("<tr>");
            Frame::new("</tr>")
        }
        Tag::TableCell => {
            if in_table_head {
                out.push_str("<th>");
                Frame::new("</th>")
            } else {
                out.push_str("<td>");
                Frame::new("</td>")
            }
        }
        // Anything not handled above (e.g. footnote definitions, metadata blocks) contributes no
        // wrapper; its inner text still renders. The empty close keeps the stack balanced.
        _ => Frame::new(""),
    }
}

struct ActiveCodeBlock {
    language_token: Option<String>,
    source: String,
}

impl ActiveCodeBlock {
    fn new(kind: CodeBlockKind) -> Self {
        Self {
            language_token: language_token(&kind),
            source: String::new(),
        }
    }
}

fn push_code_block(out: &mut String, block: ActiveCodeBlock) {
    let highlighted = highlight_snippet(&block.source, block.language_token.as_deref());
    let class = block
        .language_token
        .as_deref()
        .map(|lang| format!(" class=\"language-{}\"", escape_attr(lang)))
        .unwrap_or_default();

    out.push_str("<div class=\"code-block\">");
    out.push_str("<div class=\"code-block-head\"><span>");
    push_escaped(out, &highlighted.language);
    out.push_str("</span></div>");
    out.push_str("<pre><code");
    out.push_str(&class);
    if highlighted.recognized_language {
        out.push_str(" data-highlighted=\"true\"");
    }
    out.push('>');
    out.push_str(&highlighted.html);
    out.push_str("</code></pre></div>");
}

fn heading_number(level: HeadingLevel) -> u8 {
    match level {
        HeadingLevel::H1 => 1,
        HeadingLevel::H2 => 2,
        HeadingLevel::H3 => 3,
        HeadingLevel::H4 => 4,
        HeadingLevel::H5 => 5,
        HeadingLevel::H6 => 6,
    }
}

/// Extract a safe language token for a fenced code block.
fn language_token(kind: &CodeBlockKind) -> Option<String> {
    let CodeBlockKind::Fenced(info) = kind else {
        return None;
    };
    let lang: String = info
        .split_whitespace()
        .next()
        .unwrap_or("")
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-' || *c == '+')
        .collect();
    if lang.is_empty() { None } else { Some(lang) }
}

/// Allow only schemes that cannot execute script or exfiltrate via navigation.
fn safe_href(url: &str) -> Option<String> {
    let trimmed = url.trim();
    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with("http://") || lower.starts_with("https://") || lower.starts_with("mailto:")
    {
        Some(trimmed.to_string())
    } else {
        None
    }
}

/// Bare URL candidates (GFM extended autolinks, minus the `www.` form): `http://` or `https://` at
/// the start of a run or after whitespace or an opening delimiter, then everything up to whitespace
/// or `<`.
/// Trailing punctuation is trimmed afterwards by [`trim_url`].
static URL_PATTERN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)(?:^|[\s(\[{'"*_~])(https?://[A-Za-z0-9][^\s<]*)"#)
        .expect("hard-coded URL autolink regex must compile")
});

/// Drop trailing characters that end the sentence rather than the URL: punctuation and quotes,
/// and a closing bracket with no matching opener inside the URL (`(see https://x.y/a_(b))`).
fn trim_url(mut url: &str) -> &str {
    // Closers minus openers for `()`, `[]` and `{}`, counted once and updated as characters are
    // trimmed, so a long run of closing brackets costs linear rather than quadratic time.
    let mut excess = [0isize; 3];
    for c in url.chars() {
        match c {
            ')' => excess[0] += 1,
            '(' => excess[0] -= 1,
            ']' => excess[1] += 1,
            '[' => excess[1] -= 1,
            '}' => excess[2] += 1,
            '{' => excess[2] -= 1,
            _ => {}
        }
    }
    while let Some(last) = url.chars().next_back() {
        let trim = match last {
            '?' | '!' | '.' | ',' | ':' | ';' | '*' | '_' | '~' | '\'' | '"' => true,
            ')' | ']' | '}' => {
                let slot = &mut excess[match last {
                    ')' => 0,
                    ']' => 1,
                    _ => 2,
                }];
                let unbalanced = *slot > 0;
                if unbalanced {
                    *slot -= 1;
                }
                unbalanced
            }
            _ => false,
        };
        if !trim {
            break;
        }
        url = &url[..url.len() - last.len_utf8()];
    }
    url
}

/// Escape a prose run, turning bare URLs into links and resolved file paths into
/// `.path-link` buttons. Paths are only looked for between URLs, so no part of a URL becomes one.
fn push_linkified(out: &mut String, text: &str, scope: &FileScope) {
    let mut pos = 0;
    for captures in URL_PATTERN.captures_iter(text) {
        let Some(mat) = captures.get(1) else {
            continue;
        };
        // The pattern guarantees a host character after the scheme, which trimming never removes.
        let url = trim_url(mat.as_str());
        push_paths(out, &text[pos..mat.start()], scope);
        out.push_str(&format!(
            "<a href=\"{}\" target=\"_blank\" rel=\"noopener noreferrer\">",
            escape_attr(url)
        ));
        push_escaped(out, url);
        out.push_str("</a>");
        pos = mat.start() + url.len();
    }
    push_paths(out, &text[pos..], scope);
}

/// Escape a text run and wrap any resolved file paths in `.path-link` buttons.
fn push_paths(out: &mut String, text: &str, scope: &FileScope) {
    let spans = linkify_text(text, scope);
    let mut pos = 0;
    for span in spans {
        // `linkify_text` yields spans in order; skip any that overlap what we already emitted.
        if span.start < pos || span.end > text.len() || span.start > span.end {
            continue;
        }
        push_escaped(out, &text[pos..span.start]);
        out.push_str("<button type=\"button\" class=\"path-link\" data-path=\"");
        out.push_str(&escape_attr(&span.path));
        out.push('"');
        if let Some(line) = span.line {
            out.push_str(&format!(" data-line=\"{line}\""));
        }
        out.push('>');
        push_escaped(out, &text[span.start..span.end]);
        out.push_str("</button>");
        pos = span.end;
    }
    push_escaped(out, &text[pos..]);
}

fn push_escaped(out: &mut String, s: &str) {
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(c),
        }
    }
}

fn escape_attr(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    push_escaped(&mut out, s);
    out
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::Path;

    use super::*;

    fn unrestricted(workspace: &Path) -> FileScope {
        FileScope::new(workspace, vec!["/".into()])
    }

    fn render(text: &str) -> String {
        render_markdown(text, &unrestricted(Path::new("/nonexistent-root")))
    }

    #[test]
    fn emphasis_and_inline_code_render() {
        assert_eq!(
            render("This is **bold** and *italic* and `code`."),
            "<p>This is <strong>bold</strong> and <em>italic</em> and <code>code</code>.</p>"
        );
    }

    #[test]
    fn headings_and_lists_render() {
        let html = render("# Title\n\n- one\n- two\n");
        assert!(html.contains("<h1>Title</h1>"));
        assert!(html.contains("<ul><li>one</li><li>two</li></ul>"));
    }

    #[test]
    fn ordered_list_start_is_preserved() {
        let html = render("3. three\n4. four\n");
        assert!(html.contains("<ol start=\"3\">"));
    }

    #[test]
    fn fenced_code_block_keeps_language_and_escapes() {
        let html = render("```rust\nlet x = &y < z;\n```");
        assert!(html.contains("<div class=\"code-block\">"));
        assert!(html.contains("<div class=\"code-block-head\"><span>Rust</span></div>"));
        assert!(html.contains("<code class=\"language-rust\" data-highlighted=\"true\">"));
        assert!(html.contains("&lt;"));
        assert!(!html.contains("< z"));
    }

    #[test]
    fn fenced_code_block_with_unknown_language_falls_back_safely() {
        let html = render("```no-such-language\n<&>\n```");
        assert!(
            html.contains("<div class=\"code-block-head\"><span>no-such-language</span></div>")
        );
        assert!(html.contains("<code class=\"language-no-such-language\">"));
        assert!(html.contains("&lt;&amp;&gt;"));
        assert!(!html.contains("data-highlighted=\"true\""));
    }

    #[test]
    fn code_block_without_language_gets_plain_text_label() {
        let html = render("```\nplain text\n```");
        assert!(html.contains("<div class=\"code-block-head\"><span>Plain Text</span></div>"));
        assert!(html.contains("<code>"));
        assert!(html.contains("plain text"));
    }

    #[test]
    fn raw_html_is_escaped_not_passed_through() {
        let html = render("<img src=x onerror=alert(1)> plain");
        assert!(!html.contains("<img"));
        assert!(html.contains("&lt;img src=x onerror=alert(1)&gt;"));
    }

    #[test]
    fn javascript_link_scheme_is_dropped() {
        let html = render("[click](javascript:alert(1))");
        assert!(!html.contains("href"));
        assert!(html.contains("click"));
    }

    #[test]
    fn http_link_is_allowed_and_escaped() {
        let html = render("[docs](https://example.com/a?b=1&c=2)");
        assert!(html.contains("<a href=\"https://example.com/a?b=1&amp;c=2\""));
        assert!(html.contains("target=\"_blank\""));
        assert!(html.contains("rel=\"noopener noreferrer\""));
    }

    #[test]
    fn table_renders_head_and_body() {
        let html = render("| a | b |\n| - | - |\n| 1 | 2 |\n");
        assert!(html.contains("<table><thead><tr><th>a</th><th>b</th></tr></thead><tbody>"));
        assert!(html.contains("<tr><td>1</td><td>2</td></tr></tbody></table>"));
    }

    #[test]
    fn existing_path_is_linkified_but_not_inside_code() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        fs::write(root.join("main.rs"), "fn main() {}").unwrap();

        let html = render_markdown("see main.rs:12 and `main.rs`", &unrestricted(&root));
        assert!(html.contains(
            "<button type=\"button\" class=\"path-link\" data-path=\"main.rs\" data-line=\"12\">main.rs:12</button>"
        ));
        // The occurrence inside inline code stays literal.
        assert!(html.contains("<code>main.rs</code>"));
    }

    #[test]
    fn strikethrough_and_task_list_render() {
        assert!(render("~~gone~~").contains("<del>gone</del>"));
        let tasks = render("- [x] done\n- [ ] todo\n");
        assert!(tasks.contains("<input type=\"checkbox\" checked disabled>"));
        assert!(tasks.contains("<input type=\"checkbox\" disabled>"));
    }

    fn link(href: &str, text: &str) -> String {
        format!("<a href=\"{href}\" target=\"_blank\" rel=\"noopener noreferrer\">{text}</a>")
    }

    #[test]
    fn bare_urls_become_links() {
        let html = render("see https://example.com/a?b=1&c=2 and http://x.org now");
        assert_eq!(
            html,
            format!(
                "<p>see {} and {} now</p>",
                link(
                    "https://example.com/a?b=1&amp;c=2",
                    "https://example.com/a?b=1&amp;c=2"
                ),
                link("http://x.org", "http://x.org"),
            )
        );
    }

    #[test]
    fn relative_markdown_link_text_still_becomes_a_path_button() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        fs::create_dir(root.join("src")).unwrap();
        fs::write(root.join("src/lib.rs"), "").unwrap();

        let html = render_markdown(
            "[src/lib.rs](src/lib.rs) ![see src/lib.rs](x.png)",
            &unrestricted(&root),
        );
        assert_eq!(html.matches("class=\"path-link\"").count(), 2);
        assert!(!html.contains("<a "));
    }

    #[test]
    fn long_run_of_closing_brackets_is_trimmed() {
        let text = format!("https://x.org/a(b){}", ")".repeat(100_000));
        let html = render(&text);
        assert!(html.contains(&link("https://x.org/a(b)", "https://x.org/a(b)")));
    }

    #[test]
    fn www_without_scheme_is_not_linked() {
        assert_eq!(
            render("Go to www.example.com."),
            "<p>Go to www.example.com.</p>"
        );
    }

    #[test]
    fn url_trailing_punctuation_and_unbalanced_brackets_are_trimmed() {
        let html =
            render("(see https://en.wikipedia.org/wiki/Rust_(language)), or \"https://x.org/a\"!");
        assert!(html.contains(&format!(
            "(see {}),",
            link(
                "https://en.wikipedia.org/wiki/Rust_(language)",
                "https://en.wikipedia.org/wiki/Rust_(language)"
            )
        )));
        assert!(html.contains(&format!(
            "&quot;{}&quot;!",
            link("https://x.org/a", "https://x.org/a")
        )));
    }

    #[test]
    fn url_with_underscores_stays_one_link() {
        let html = render("https://example.com/foo_bar_baz/x_y");
        assert_eq!(
            html,
            format!(
                "<p>{}</p>",
                link(
                    "https://example.com/foo_bar_baz/x_y",
                    "https://example.com/foo_bar_baz/x_y"
                )
            )
        );
    }

    #[test]
    fn urls_are_not_linkified_in_code_or_existing_links() {
        let html = render("`https://a.org` [https://b.org](https://c.org) <https://d.org>");
        assert!(html.contains("<code>https://a.org</code>"));
        assert!(html.contains(&link("https://c.org", "https://b.org")));
        assert!(html.contains(&link("https://d.org", "https://d.org")));
        assert_eq!(html.matches("<a ").count(), 2);
    }

    #[test]
    fn non_urls_are_left_alone() {
        assert_eq!(
            render("https:// and www. and xhttps://a.org"),
            "<p>https:// and www. and xhttps://a.org</p>"
        );
        let html = render("[click](javascript:alert(1)) https://x.org");
        assert_eq!(html.matches("href").count(), 1);
    }

    #[test]
    fn paths_link_beside_urls_but_not_inside_them_or_inside_links() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        fs::create_dir(root.join("src")).unwrap();
        fs::write(root.join("src/lib.rs"), "").unwrap();

        let html = render_markdown(
            "https://example.com/src/lib.rs src/lib.rs [src/lib.rs](https://e.org)",
            &unrestricted(&root),
        );
        assert_eq!(html.matches("class=\"path-link\"").count(), 1);
        assert!(html.contains(&link(
            "https://example.com/src/lib.rs",
            "https://example.com/src/lib.rs"
        )));
        assert!(html.contains(&link("https://e.org", "src/lib.rs")));
    }

    #[test]
    fn plain_text_has_no_stray_markup() {
        assert_eq!(render("just text"), "<p>just text</p>");
    }
}
