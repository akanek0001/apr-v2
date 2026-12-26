// Character reel tests. No real API is called: every request to Google is answered by a stub.
// usage: node video-editor/tests/reel.test.js   (needs playwright and ffmpeg)
const assert = require("node:assert/strict"), fs = require("fs"), os = require("os"), path = require("path");
const {execFileSync} = require("child_process");
const {chromium} = require("playwright");

const APP = "file://" + path.resolve(__dirname, "../index.html");
const TMP = fs.mkdtempSync(path.join(os.tmpdir(), "reel-test-"));
const KEY = "test-key-not-real";

/* 1.2 s: tone, silence, tone */
function wav(rate = 24000){
  const n = Math.round(rate * 1.2), b = Buffer.alloc(n * 2);
  for (let i = 0; i < n; i++) { const t = i / rate; b.writeInt16LE(t < .5 || t > .7 ? Math.round(12000 * Math.sin(2 * Math.PI * 220 * t)) : 0, i * 2); }
  const h = Buffer.alloc(44);
  h.write("RIFF", 0); h.writeUInt32LE(36 + b.length, 4); h.write("WAVEfmt ", 8); h.writeUInt32LE(16, 16); h.writeUInt16LE(1, 20); h.writeUInt16LE(1, 22);
  h.writeUInt32LE(rate, 24); h.writeUInt32LE(rate * 2, 28); h.writeUInt16LE(2, 32); h.writeUInt16LE(16, 34); h.write("data", 36); h.writeUInt32LE(b.length, 40);
  return {file:Buffer.concat([h, b]), pcm:b};
}

(async () => {
  const browser = await chromium.launch();
  const page = await browser.newPage({viewport:{width:1400, height:900}, acceptDownloads:true});
  const errors = [], outside = [], calls = [];
  page.on("pageerror", e => errors.push(e.message));
  page.on("console", m => m.type() === "error" && errors.push(m.text()));
  page.on("request", r => { if (/^https?:/.test(r.url()) && !r.url().startsWith("https://generativelanguage.googleapis.com/")) outside.push(r.url()); });
  let sample;
  await page.route("https://generativelanguage.googleapis.com/**", async route => {
    const req = route.request();
    if (req.method() === "OPTIONS") return route.fulfill({status:204, headers:{"access-control-allow-origin":"*", "access-control-allow-headers":"*"}});
    const body = req.postDataJSON();
    calls.push({url:req.url(), key:req.headers()["x-goog-api-key"], body});
    const kind = body.response_format?.type;
    const content = kind === "audio" ? {type:"audio", mime_type:"audio/L16;rate=24000", data:wav().pcm.toString("base64")}
      : kind === "image" ? {type:"image", mime_type:"image/png", data:sample}
      : {type:"text", text:"```\n[導入]\n大見出し: 下書き\nナレ: はじめます。\n[項目]\nタイトル: ひとつ\n図解: 一覧\nラベル: あ / い\nナレ: 説明です。\n[まとめ]\n呼びかけ: 見てね\nナレ: おわり。\n```"};
    await route.fulfill({json:{status:"completed", usage:{total_input_tokens:10, total_output_tokens:40}, steps:[{type:"model_output", content:[content]}]}, headers:{"access-control-allow-origin":"*"}});
  });
  const step = name => console.log("ok -", name);
  const confirm = label => page.click(`.modal button:has-text("${label}")`);
  const section = title => page.evaluate(t => { [...document.querySelectorAll("#panel details")].find(d => d.querySelector("summary").textContent.startsWith(t)).open = true; }, title);
  const button = text => page.click(`#panel button:has-text("${text}")`);

  await page.goto(APP);
  await page.click('#homeRail button:has-text("キャラリール")');
  await page.waitForSelector("#panel details");
  const LINES = await page.evaluate(() => narrationOf(parseScript(REEL_SAMPLE)).length);
  let s = await page.evaluate(() => ({w:P.w, h:P.h, clips:P.clips.length, chara:P.items.filter(i => i.type === "chara").length, cards:P.items.filter(i => i.type === "card").map(i => i.diagram), subs:P.items.filter(i => i.sub).length, total:total(P)}));
  assert.deepEqual([s.w, s.h, s.clips, s.chara, s.subs], [1080, 1920, 7, 7, LINES]);
  assert.ok(s.total >= 75 && s.total <= 85, "sample length " + s.total);
  assert.deepEqual(s.cards, ["save", "check", "clock", "list", "connect", "notify", "grid"]);
  step("sample script is laid out as editable pages and items");

  const drawn = await page.evaluate(() => Object.keys(DIAGRAM_TYPES).map(type => {
    const c = document.createElement("canvas"); c.width = 900; c.height = 520;
    drawDiagram(c.getContext("2d"), {diagram:type, labels:"a\nb\nc\nd"}, 99);
    return [type, c.getContext("2d").getImageData(0, 0, 900, 520).data.some(v => v)];
  }));
  assert.deepEqual(drawn.filter(d => !d[1]), []);
  step("every diagram type draws");

  const round = await page.evaluate(sampleProject => {
    const a = parseScript(REEL_SAMPLE), b = parseScript(toScript(a)), c = fromSkillProject(toSkillProject(a));
    const d = fromSkillProject(sampleProject);
    let bad = ""; try { parseScript("[導入]\nナレ: a"); } catch (e) { bad = e.message; }
    return {a:JSON.stringify(a), b:JSON.stringify(b), c:JSON.stringify(c), d, bad};
  }, {theme:"christmas", intro:{telop:["x", "y"], big:"z", narration:["あ", {text:"い|う", read:"いう"}]}, features:[{title:"t", sub:"s", narration:["n"]}], outro:{telop:[], cta:"c", narration:["o"]}});
  assert.equal(round.a, round.b); assert.equal(round.a, round.c);
  assert.equal(round.d.theme, "christmas"); assert.equal(round.d.intro.narration[1].read, "いう"); assert.ok(round.bad);
  step("script text and project.json round-trip");

  await section("4.");
  assert.match(await page.locator("#panel details:nth-of-type(4) .usage").innerText(), /使用量の目安：AIナレーション/);
  await button("AIで未作成の行を読み上げる");
  assert.equal(calls.length, 0, "no key, no request");
  await page.evaluate(k => { aiKey = k; redrawReel(); }, KEY);
  await section("4.");
  await button("AIで未作成の行を読み上げる"); await confirm("キャンセル");
  assert.equal(calls.length, 0, "cancel sends nothing");
  await button("AIで未作成の行を読み上げる"); await confirm("生成する");
  await page.waitForFunction(n => P.audios.filter(a => a.lip !== undefined).length === n && !reelBusy, LINES, {timeout:30000});
  assert.equal(calls.length, LINES);
  assert.ok(calls.every(c => c.key === KEY && !c.url.includes(KEY) && !JSON.stringify(c.body).includes(KEY)));
  step("narration: one confirmed request per line, key only in the header");

  const lips = await page.evaluate(() => { const a = P.audios.find(a => a.lip !== undefined); const at = x => mouthAt(P, a.start + x);
    return {tone:at(.2), silent:at(.6), again:at(.9), aligned:P.items.filter(i => i.sub).every((s, i) => Math.abs(s.start - P.audios.filter(a => a.lip !== undefined)[i].start) < 1e-6)}; });
  assert.ok(lips.tone && lips.again); assert.equal(lips.silent, null); assert.ok(lips.aligned);
  step("mouth follows the narration audio and closes in silence");

  const kept = await page.evaluate(async () => { P.items.push(newItem("shape", {id:"mine"})); await rebuildReel(); return {mine:P.items.some(i => i.id === "mine"), n:P.audios.filter(a => a.lip !== undefined).length}; });
  assert.deepEqual(kept, {mine:true, n:LINES});
  step("rebuilding keeps the voices and hand-added items");

  /* character poses on a green screen, the second one drawn at another size */
  const png = await page.evaluate(() => [1, 1.2].map(k => {
    const c = document.createElement("canvas"); c.width = 300 * k; c.height = 400 * k; const g = c.getContext("2d"); g.scale(k, k);
    g.fillStyle = "#00ff00"; g.fillRect(0, 0, 300, 400); g.fillStyle = "#c04040"; g.fillRect(90, 80, 120, 220); g.fillRect(105, 300, 35, 70); g.fillRect(160, 300, 35, 70); g.fillStyle = "#4040c0"; g.fillRect(5, 5, 6, 6);
    return c.toDataURL("image/png").split(",")[1];
  }));
  sample = png[0];
  const files = ["neutral", "a"].map((n, i) => { const f = path.join(TMP, n + ".png"); fs.writeFileSync(f, Buffer.from(png[i], "base64")); return f; });
  await section("3.");
  let chooser = page.waitForEvent("filechooser"); await button("ポーズ画像を取り込む"); await (await chooser).setFiles(files);
  await page.waitForFunction(() => P.reel.character.sprites?.a);
  s = await page.evaluate(() => { const sp = P.reel.character.sprites, m = media.get(sp.neutral.id), c = document.createElement("canvas"); c.width = m.el.naturalWidth; c.height = m.el.naturalHeight; c.getContext("2d").drawImage(m.el, 0, 0);
    return {w:c.width, h:c.height, k:sp.a.k, onItems:P.items.filter(i => i.type === "chara").every(i => i.sprites?.neutral), corner:c.getContext("2d").getImageData(0, 0, 1, 1).data[3]}; });
  assert.ok(Math.abs(s.w - 120) <= 3 && Math.abs(s.h - 290) <= 3, `cutout ${s.w}x${s.h}`);
  assert.ok(Math.abs(s.k - 1 / 1.2) < .03, "scale " + s.k); assert.ok(s.onItems);
  step("pose images are cut out, stray blobs dropped, sizes matched");

  calls.length = 0;
  await section("3.");
  await page.fill('#panel textarea[aria-label="キャラクターの説明"]', "テスト用の四角い精");
  assert.match(await page.locator("#panel details:nth-of-type(3) .usage").innerText(), /AI画像（1K）×5件/);
  await button("AIでポーズ画像5枚を生成"); await confirm("生成する");
  await page.waitForFunction(() => !reelBusy && P.reel.character.sprites?.spread, null, {timeout:30000});
  assert.equal(calls.length, 5); assert.equal(calls[1].body.input[1].type, "image");
  step("pose generation: confirmed, five requests, later poses use the first as reference");

  await section("1.");
  await page.fill('#panel input[aria-label="題材"]', "テスト");
  assert.match(await page.locator("#panel details:nth-of-type(1) .usage").innerText(), /台本の下書き/);
  await button("AIで台本を下書き");
  await page.waitForFunction(() => P.reel.script.includes("下書き"));
  step("AI script draft is validated and placed in the editor");

  const video = path.join(TMP, "ref.webm");
  execFileSync("ffmpeg", ["-v", "error", "-f", "lavfi", "-i", "color=red:s=180x320:d=2", "-f", "lavfi", "-i", "color=blue:s=180x320:d=2", "-filter_complex", "concat=n=2", "-c:v", "libvpx", "-y", video]);
  await section("2.");
  chooser = page.waitForEvent("filechooser"); await button("場面一覧を作る"); await (await chooser).setFiles(video);
  await page.waitForFunction(() => reelState.ref);
  const cuts = await page.evaluate(() => reelState.ref.cuts);
  assert.equal(cuts.length, 2); assert.ok(Math.abs(cuts[1] - 2) <= .5);
  step("reference video scene changes are found locally");

  await section("5.");
  let download = page.waitForEvent("download"); await button("カバー画像(PNG)を保存");
  const cover = path.join(TMP, "cover.png"); await (await download).saveAs(cover);
  assert.ok(fs.statSync(cover).size > 50000);
  step("cover PNG is saved");

  const stored = await page.evaluate(async () => { await save(); return JSON.stringify(await store("projects", "getAll")); });
  assert.ok(!stored.includes(KEY));
  await page.reload();
  await page.click("#recent .thumb");
  await page.waitForFunction(() => P?.items.some(i => i.type === "chara" && i.sprites && media.get(i.sprites.neutral.id)));
  step("project reopens with its images; the key is not in project data");

  /* a short export, with a short script */
  await page.evaluate(async () => { P.reel.bgm = true; P.reel.script = "[導入]\nナレ: a\n[項目]\nタイトル: b\nナレ: c\n[まとめ]\nナレ: d\n"; await rebuildReel(); P.clips.forEach(c => c.dur = 1); P.items.forEach(i => { i.start = Math.min(i.start, 2); i.dur = 1; }); P.audios = []; commit(); });
  await page.click("#exportBtn"); await page.click('.modal button:has-text("動画")');
  await page.waitForSelector('.modal h2:has-text("書き出しが完了しました")', {timeout:30000});
  step("video export finishes");

  const hosted = await browser.newPage();
  hosted.on("pageerror", e => errors.push(e.message));
  await hosted.addInitScript(() => { window.claude = {use:async () => null}; });
  await hosted.goto(APP);
  await hosted.click('#homeRail button:has-text("キャラリール")');
  await hosted.waitForSelector("#panel details");
  assert.equal(await hosted.locator('#panel button:has-text("AIで")').count(), 0);
  step("inside claude.ai the AI buttons are absent");

  assert.deepEqual(outside, []);
  assert.deepEqual(errors, []);
  step("no other hosts contacted, no page errors");
  await browser.close();
  fs.rmSync(TMP, {recursive:true, force:true});
})().catch(e => { console.error(e); process.exit(1); });
