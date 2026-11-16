"""
Real-Time Stream Consumer & Anti-Cheat Engine (Speed Layer)
═══════════════════════════════════════════════════════════
Consumes all Kafka topics:
  - player-events -> raw_player_events
  - game-state    -> raw_game_state + REAL-TIME ANTI-CHEAT ANALYSIS
  - match-logs    -> raw_match_logs
  - purchases     -> raw_purchases
  - chat-messages -> raw_chat_messages

Real-Time Anti-Cheat Flags:
  - Velocity > 300 -> SPEEDHACK
  - Headshot rate > 85% -> AIMBOT
  - Reaction time < 100ms -> AIMBOT / INHUMAN REACTION
  - Accuracy > 85% -> MACRO / SCRIPT

Outputs:
  - Raw event persistence in PostgreSQL
  - Instant fraud reports in serving_cheat_reports
  - Hot key cache in Redis for sub-second lookups
"""

import os
import json
import time
from datetime import datetime, timezone
import psycopg2
from psycopg2.extras import execute_values
import redis
from kafka import KafkaConsumer
from loguru import logger
from dotenv import load_dotenv

load_dotenv()

# ── Config ──────────────────────────────────────────────────
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
POSTGRES_HOST   = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT   = int(os.getenv("POSTGRES_PORT", 5432))
POSTGRES_USER   = os.getenv("POSTGRES_USER", "gameadmin")
POSTGRES_PASS   = os.getenv("POSTGRES_PASSWORD", "gamepass123")
POSTGRES_DB     = os.getenv("POSTGRES_DB", "gaming_analytics")
REDIS_HOST      = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT      = int(os.getenv("REDIS_PORT", 6379))

# Thresholds
SPEEDHACK_LIMIT      = 300.0
AIMBOT_HEADSHOT_MIN  = 0.85
AIMBOT_REACTION_MAX  = 100
MACRO_ACCURACY_MIN   = 85.0


def get_pg_connection():
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        user=POSTGRES_USER,
        password=POSTGRES_PASS,
        dbname=POSTGRES_DB,
    )


def run_consumer():
    logger.info("⚡ Starting Real-Time Gaming Stream Consumer & Anti-Cheat Engine...")
    
    # Connect Redis
    try:
        r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0, decode_responses=True)
        r.ping()
        logger.info("✅ Connected to Redis successfully!")
    except Exception as e:
        logger.warning(f"Redis connection warning: {e}")
        r = None

    # Connect Postgres
    conn = get_pg_connection()
    conn.autocommit = True
    cursor = conn.cursor()
    logger.info("✅ Connected to PostgreSQL successfully!")

    topics = ["player-events", "game-state", "match-logs", "purchases", "chat-messages"]
    consumer = KafkaConsumer(
        *topics,
        bootstrap_servers=[KAFKA_BOOTSTRAP],
        auto_offset_reset="latest",
        enable_auto_commit=True,
        group_id="gaming-analytics-core-engine",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    logger.info(f"🎧 Listening to Kafka topics: {', '.join(topics)}")

    event_count = 0
    cheat_count = 0

    for message in consumer:
        topic = message.topic
        data = message.value
        event_count += 1

        try:
            if topic == "player-events":
                cursor.execute("""
                    INSERT INTO raw_player_events 
                    (event_id, player_id, session_id, match_id, event_type, payload, client_ts)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (event_id) DO NOTHING
                """, (
                    data["event_id"], data["player_id"], data["session_id"],
                    data.get("match_id"), data["event_type"], json.dumps(data.get("payload", {})),
                    data["client_ts"]
                ))

            elif topic == "game-state":
                # 1. Insert raw state
                cursor.execute("""
                    INSERT INTO raw_game_state 
                    (state_id, match_id, player_id, tick_number, position_x, position_y, position_z,
                     velocity, health, kills, headshot_rate, reaction_time_ms, state_ts)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (state_id) DO NOTHING
                """, (
                    data["state_id"], data["match_id"], data["player_id"], data.get("tick_number", 0),
                    data["position"]["x"], data["position"]["y"], data["position"]["z"],
                    data["velocity"], data["health"], data.get("kills", 0),
                    data["headshot_rate"], data["reaction_time_ms"], data["state_ts"]
                ))

                # 2. REAL-TIME SPEED LAYER CHEAT EVALUATION
                velocity = data.get("velocity", 0.0)
                headshot = data.get("headshot_rate", 0.0)
                reaction = data.get("reaction_time_ms", 999)
                accuracy = data.get("accuracy_pct", 0.0)
                pre_flags = data.get("cheat_flags", [])

                rules_triggered = []
                confidence = 0.0
                cheat_type = None

                if velocity > SPEEDHACK_LIMIT:
                    rules_triggered.append(f"VELOCITY_LIMIT_EXCEEDED ({velocity:.1f} u/s)")
                    cheat_type = "speedhack"
                    confidence += 0.75

                if headshot > AIMBOT_HEADSHOT_MIN:
                    rules_triggered.append(f"INHUMAN_HEADSHOT_RATE ({headshot*100:.1f}%)")
                    cheat_type = "aimbot"
                    confidence += 0.65

                if reaction < AIMBOT_REACTION_MAX:
                    rules_triggered.append(f"INHUMAN_REACTION_TIME ({reaction}ms)")
                    cheat_type = cheat_type or "aimbot"
                    confidence += 0.60

                if accuracy > MACRO_ACCURACY_MIN:
                    rules_triggered.append(f"UNNATURAL_ACCURACY_CONSISTENCY ({accuracy:.1f}%)")
                    cheat_type = cheat_type or "macro"
                    confidence += 0.40

                if pre_flags:
                    rules_triggered.extend(pre_flags)
                    confidence += 0.20

                confidence = min(round(confidence, 2), 1.0)

                # If flagged with confidence > 0.5, log to serving layer!
                if rules_triggered and confidence >= 0.5:
                    cheat_count += 1
                    cheat_type = cheat_type or "unauthorized_modification"

                    cursor.execute("""
                        INSERT INTO serving_cheat_reports
                        (player_id, match_id, cheat_type, confidence_score, detection_method, triggered_rules, evidence_payload, status)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    """, (
                        data["player_id"], data["match_id"], cheat_type, confidence,
                        "real_time_stream_engine", rules_triggered, json.dumps(data), "pending"
                    ))

                    # Cache in Redis
                    if r:
                        r.setex(f"cheater:{data['player_id']}", 3600, json.dumps({
                            "type": cheat_type,
                            "confidence": confidence,
                            "rules": rules_triggered,
                            "detected_at": datetime.now(timezone.utc).isoformat()
                        }))
                        r.incr("stats:total_cheats_flagged")

                    logger.warning(f"🚨 CHEATER FLAGGED | Player: {data['player_id']} | Type: {cheat_type} | Conf: {confidence*100}% | Rules: {rules_triggered}")

            elif topic == "purchases":
                cursor.execute("""
                    INSERT INTO raw_purchases
                    (purchase_id, player_id, item_id, item_type, amount_usd, currency, status, purchase_ts)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (purchase_id) DO NOTHING
                """, (
                    data["purchase_id"], data["player_id"], data["item_id"], data["item_type"],
                    data["amount_usd"], data.get("currency", "USD"), data.get("status", "completed"),
                    data["purchase_ts"]
                ))

            elif topic == "chat-messages":
                cursor.execute("""
                    INSERT INTO raw_chat_messages
                    (message_id, player_id, match_id, channel, message_text, flagged, client_ts)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (message_id) DO NOTHING
                """, (
                    data["message_id"], data["player_id"], data.get("match_id"), data["channel"],
                    data["message_text"], data.get("flagged", False), data["client_ts"]
                ))

            elif topic == "match-logs":
                cursor.execute("""
                    INSERT INTO raw_match_logs
                    (log_id, match_id, match_mode, map_name, start_ts, end_ts, winner_team, players, stats)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (log_id) DO NOTHING
                """, (
                    data["log_id"], data["match_id"], data["match_mode"], data["map_name"],
                    data.get("start_ts"), data.get("end_ts"), data.get("winner"),
                    json.dumps(data.get("players", [])), json.dumps(data.get("player_stats", {}))
                ))

            if event_count % 50 == 0:
                logger.info(f"📊 Processed {event_count} events from Kafka | Cheaters flagged so far: {cheat_count}")

        except Exception as e:
            logger.error(f"Error processing record from {topic}: {e}")


if __name__ == "__main__":
    run_consumer()
