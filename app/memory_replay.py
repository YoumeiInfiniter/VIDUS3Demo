"""Free text-only replay. No server imports, credentials, network or media."""
from __future__ import annotations

import argparse
import json
import subprocess
from math import ceil
from pathlib import Path
from time import perf_counter_ns

from show_memory import ShowMemory, compose_messages

# Inputs and host lines below are synthetic fixtures. Probe answers are never fed back.
SCENES = {
    1: ("米粒", "周六我第一次上台弹吉他，最怕突然忘和弦。", "忘了就看鼓手，显得是你们设计好的。"),
    2: ("小春", "我准备带蓝色手风琴去演出。", "蓝色手风琴先来报个到。"),
    3: ("山竹", "我把演出门票缝在了帆布包里。", "检票要带拆线器了。"),
    4: ("布丁", "我第一次表演魔术，把鸽子变成了白袜子。", "鸽子申请了带薪休假。"),
    5: ("麦茶", "开场前我把小抄写在鞋底。", "看来读稿前得先劈个叉。"),
    6: ("青团", "我演的是一棵不能动的松树。", "这次连眨眼都得看风向。"),
    7: ("远山", "我把口琴落在了末班车上。", "今晚末班车有独奏。"),
    8: ("阿梨", "我和朋友约定谢幕时一起比个三角形。", "那我负责当台下的量角器。"),
    10: ("小春", "更正一下，我带的是红色长笛。", "收到，红色长笛登场。"),
    12: ("橙子", "能给我唱首歌吗？", "这首我已经唱完了。"),
    14: ("文文", "帮我主持抽奖吧。", "中奖的是大象。"),
    18: ("老周", "漏雨伞在我花店试工，先给纸花还是鲜花浇水？",
         "纸花不能沾水，先让漏雨伞照顾鲜花，下一步得解决晴天怎么上班。"),
    41: ("米粒", "我练会了！这回你说谁能下班了？", "先把这份好消息收好。"),
    51: ("小春", "你还记得我要带什么颜色的什么东西上台吗？", "等你上台那天我坐第一排。"),
    60: ("北风", "回到花店试工，刚才咱们安排到哪一步了？", "我们接着面试。"),
}
PROBES = (41, 51, 60)
TOPICS = ("演出准备", "花店试工", "深夜食堂")
SNACKS = "烤红薯 米糕 煎饺 绿豆汤 炒粉 馄饨 小笼包 水果茶 蛋挞 烧麦".split()


def focus(name, text, uid=""):
    return dict(kind="normal", events=[dict(speaker=name, text=text, viewer_id=uid)])


def config(topic):
    return dict(personality="你是深夜电台的主持人阿满，幽默、亲切、有分寸。",
                style="像老朋友聊天，能接上之前的玩笑就顺口接，不清楚就问，不要瞎猜。",
                themeTitle=topic, mainline="接住听众分享，顺着有意思的细节聊两句。")


def scene(i):
    topic = TOPICS[0 if i <= 15 else 1 if i <= 18 or i == 60 else 2]
    snack = SNACKS[i % len(SNACKS)]
    default = (f"夜猫{i}", f"今天第{i}号餐车有{snack}。", f"来份{snack}，趁热分给大家。")
    name, text, host = SCENES.get(i, default)
    state = {12: "interrupted", 14: "failed"}.get(i, "sent")
    return focus(name, text), config(topic), state, host


def inspect_turn(memory, event, cfg):
    result = {}
    for label in ("old", "new"):
        start = perf_counter_ns()
        messages, prompt, refs = compose_messages(memory, event, cfg, baseline=label == "old")
        elapsed = (perf_counter_ns() - start) / 1e6
        result[label] = dict(messages=messages, sources=refs, ms=elapsed,
                             chars=sum(len(m["content"]) for m in messages))
    return result, prompt


def replay(compressor=None, count=60):
    memory = ShowMemory("fiction-A", compressor, model_batches=1)
    turns = []
    for i in range(1, count + 1):
        event, cfg, state, host = scene(i)
        row, prompt = inspect_turn(memory, event, cfg)
        row.update(turn=i, seconds=i*30, status=state, focus=event, fixture_host=host)
        turns.append(row)
        memory.finish(i, event, cfg, state, host, prompt=prompt)
        # Virtual time checkpoint, outside the measured reply path.
        if not memory.settle_for_replay(45):
            raise TimeoutError("replay digest timeout")
    return memory, turns


def percentile(values, p):
    return round(sorted(values)[ceil(len(values)*p)-1], 4)


def evidence(turns):
    tests = {41: ["忘和弦", "鼓手"], 51: ["红色长笛"], 60: ["漏雨伞", "晴天"]}
    for i in PROBES:
        row = turns[i-1]
        print(f"\n第{i}轮 · {row['focus']['events'][0]['text']}")
        for label in ("old", "new"):
            case = row[label]
            context = "\n".join(m["content"] for m in case["messages"][1:])
            hits = [s for s in tests[i] if s in context]
            print(f"  {label}  {case['chars']} 字符，证据 {hits or '无'}")
            for ref in case["sources"]:
                print(f"  ↳ 第{ref['source']}轮 {ref['speaker']}「{ref['viewer_quote']}」"
                      f" 主播「{ref['host_quote']}」 {ref['delivery']}")


def room_replay(relay=False):
    """Exercise the browser selection code and actual prompt builder without a live session."""
    script = Path(__file__).parent / "offline_tests" / "console_frontend_test.mjs"
    cmd = ["node", str(script), "--room-replay"]
    if relay:
        cmd.append("--relay")
    steps = json.loads(subprocess.check_output(cmd, timeout=15))
    cfg = dict(personality="你是晚上和大家聊天的女主播阿岚，像朋友一样说话，嘴损但有分寸。",
               style="像在小剧场跟观众即兴互动，顺着观众说的细节找笑点，给一句能直接说出口的话。短、自然，不解释笑点。",
               themeTitle="下班聊两句 · 打工人的尴尬瞬间",
               mainline="听观众分享摸鱼差点被发现的经历，接住当事人的问题，让直播间也能跟着乐。",
               queue="观众正在分享亲身经历。", redLines="不编造观众的经历，不羞辱当事人，不主动报金额。")
    memory = ShowMemory("fiction-park")
    previous = ["小陈，今天工作日，人多不多？", "啊？请病假去迪士尼，偏偏遇到了自己领导？那你俩对上眼没有？"]
    for i, host in enumerate(previous):
        event = steps[i]["focus"]
        _, prompt, _ = compose_messages(memory, event, cfg)
        memory.finish(i+1, event, cfg, "sent", host, prompt=prompt)
    last = steps[-1]
    print("弹幕视野 · 第 11 秒 · 离线模拟，展示模型输入，不生成回答")
    print("小陈请病假去迪士尼，撞见了领导。主问题：", last["focus"]["events"][0]["text"])
    if relay:
        print("变体 · 第 6 秒由另一名观众自称同事补充消息。")
    views = {}
    for label, mode in (("A 只看焦点", "focus"), ("B 最近窗口", "window"),
                        ("C 精选补充", "clues"), ("D 多人接话", "linked")):
        event = last[mode]
        messages, _, _ = compose_messages(memory, event, cfg)
        rows = event["room"].get("events", [])
        chars = sum(len(m["content"]) for m in messages)
        print(f"\n{label} · 参考 {len(rows)} 条 · 完整输入 {chars} 字符")
        for i, row in enumerate(rows):
            why = f"（{last[mode + 'Reasons'][i]}）" if mode in ("clues", "linked") else ""
            print(f"  #{row['id']} · {row['t']}s {row['speaker']}「{row['text']}」{why}")
        views[mode] = dict(focus=event, messages=messages, chars=chars)
    return views


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, help="写入完整回放 JSON，包含每轮模型输入")
    parser.add_argument("--speaker", default="米粒")
    parser.add_argument("--ask", help="在指定轮之前插入一条虚构弹幕，免费查看送入模型的引文")
    parser.add_argument("--before", type=int, choices=range(1, 62), default=41, metavar="1..61")
    parser.add_argument("--full", action="store_true", help="连同完整新旧提示一起显示")
    parser.add_argument("--room", action="store_true", help="离线对照 A/B/C/D 弹幕视野，需要 Node.js")
    parser.add_argument("--relay", action="store_true", help="离线对照跨观众补充的变体，需要 Node.js")
    parser.add_argument("--review", type=Path, help="离线回看已保存的实测台词 JSON")
    args = parser.parse_args()
    if args.room or args.relay:
        if args.ask or args.review:
            parser.error("弹幕对照与 --ask、--review 分开使用")
        views = room_replay(args.relay)
        dump = json.dumps(views, ensure_ascii=False, indent=2)
        if args.full:
            print(dump)
        if args.out:
            args.out.write_text(dump, encoding="utf-8")
        return
    print("离线回放 · 30 分钟虚拟节目 · 固定台词仅作输入，不调用模型或音视频")
    memory, turns = replay(count=args.before-1 if args.ask else 60)
    data = dict(archive=memory.export(), turns=turns)
    if args.ask:
        row, _ = inspect_turn(memory, focus(args.speaker, args.ask), scene(args.before)[1])
        data["query"] = row
        print(f"第 {args.before} 轮前 · {args.speaker}「{args.ask}」")
        print(f"旧版 {row['old']['chars']} 字符 · 新版 {row['new']['chars']} 字符")
        print("新版额外召回的历史片段（空列表表示只使用近期对话）")
        print(json.dumps(row if args.full else row["new"]["sources"], ensure_ascii=False, indent=2))
    else:
        evidence(turns)
        if args.full:
            print(json.dumps([turns[i-1] for i in PROBES], ensure_ascii=False, indent=2))
    if args.review:
        print("\n已保存的模型原答 · 独立对照，未回写固定剧情")
        for case in json.loads(args.review.read_text(encoding="utf-8")):
            if case.get("format"):
                print(case["format"])
            print(f"\n{case['turn']} · {case['question']}\n旧  {case['old']}\n新  {case['new']}")
    if args.out:
        args.out.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
        print(args.out)


if __name__ == "__main__":
    main()
