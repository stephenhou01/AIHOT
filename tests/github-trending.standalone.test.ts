// GitHub Trending as a web_list adapter: repository rows become dated entries with the description and stars gained.
import "./setup.ts";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { fromGithubTrending } from "@aihot/backend/sources/web-list";
import { unsupportedConfig } from "@aihot/backend/sources/config-keys";

const source = (config: Record<string, unknown>) => ({ id: "test-trending", kind: "web_list", config }) as never;

test("github trending rows become repository entries dated when seen", () => {
  const html = readFileSync(new URL("./fixtures/github-trending.html", import.meta.url), "utf8");
  const seenAt = new Date("2026-12-29T02:00:00Z");
  const items = fromGithubTrending(html, "https://github.com/trending?since=daily", source({ adapter: "github_trending" }), seenAt);
  assert.ok(items.length >= 5, `expected trending rows, got ${items.length}`);
  for (const item of items) {
    assert.match(item.url, /^https:\/\/github\.com\/[\w.-]+\/[\w.-]+$/);
    assert.equal(item.title, item.url.replace("https://github.com/", ""));
    assert.equal(item.publishedAt?.toISOString(), seenAt.toISOString());
  }
  assert.ok(items.some((i) => /stars today/.test(i.excerpt ?? "")), "excerpt carries stars gained");
  assert.deepEqual(unsupportedConfig("web_list", { url: "https://github.com/trending?since=daily", adapter: "github_trending" }), []);
});

test("reddit feeds are an ordinary rss source", () => {
  assert.deepEqual(unsupportedConfig("rss", { feedUrl: "https://www.reddit.com/r/MachineLearning/top/.rss?t=day" }), []);
});
