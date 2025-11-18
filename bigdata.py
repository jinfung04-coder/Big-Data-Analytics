# mapreduce_music_channels.py
import csv
from collections import defaultdict

CSV_PATH = r"C:\Users\jinfu\Downloads\archive (2)\USvideos.csv"  # replace with your file
MUSIC_CATEGORY_ID = "10"            # adjust if different for your region

def mapper(row):
    # expects columns: category_id, channel_title, views, likes
    if row["category_id"] == MUSIC_CATEGORY_ID:
        ch = row["channel_title"]
        views = int(row["views"])
        likes = int(row["likes"])
        yield ch, (views, likes)

def shuffle_sort(mapped_pairs):
    buckets = defaultdict(list)
    for k, v in mapped_pairs:
        buckets[k].append(v)
    return buckets.items()

def reducer(channel, values):
    total_views = sum(v for v, _ in values)
    total_likes = sum(l for _, l in values)
    engagement = (total_likes / total_views) if total_views else 0.0
    return channel, total_views, total_likes, engagement

def run():
    mapped = []
    with open(CSV_PATH, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            for kv in mapper(row):
                mapped.append(kv)

    results = []
    for channel, vals in shuffle_sort(mapped):
        results.append(reducer(channel, vals))

    # top channels by views
    results.sort(key=lambda x: x[1], reverse=True)
    for ch, v, l, e in results[:10]:
        print(f"{ch:40s} views={v:,} likes={l:,} engagement={e:.3%}")

if __name__ == "__main__":
    run()
