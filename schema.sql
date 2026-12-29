-- PipSense AI — Neon PostgreSQL Schema

CREATE TABLE IF NOT EXISTS app_settings (
    id INTEGER PRIMARY KEY DEFAULT 1,
    password TEXT NOT NULL DEFAULT '12345',
    app_title TEXT NOT NULL DEFAULT 'PipSense AI',
    tutor_name TEXT NOT NULL DEFAULT 'নাবা (তোমার ট্রেডিং বন্ধু)',
    voice_gender TEXT NOT NULL DEFAULT 'female',
    voice_rate REAL NOT NULL DEFAULT 1.0,
    demo_balance NUMERIC(14, 2) NOT NULL DEFAULT 10.00,
    features_json JSONB NOT NULL DEFAULT '{
        "autoDraw": true, "replay": true, "riskGuard": true,
        "emotionDetector": true, "voiceTTS": true, "autoRecap": true,
        "catchTrap": true, "newsShield": true, "autoJournal": true,
        "cornerAskAI": true, "streakXP": true, "mediaUpload": true
    }'::jsonb,
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

INSERT INTO app_settings (id) VALUES (1) ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS user_progress (
    user_id TEXT PRIMARY KEY DEFAULT 'owner',
    xp INTEGER NOT NULL DEFAULT 0,
    streak INTEGER NOT NULL DEFAULT 1,
    last_lesson_id INTEGER NOT NULL DEFAULT 1,
    completed_lessons JSONB NOT NULL DEFAULT '[]'::jsonb,
    trap_score INTEGER NOT NULL DEFAULT 0,
    consecutive_losses INTEGER NOT NULL DEFAULT 0,
    last_active_date DATE DEFAULT CURRENT_DATE,
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

INSERT INTO user_progress (user_id) VALUES ('owner') ON CONFLICT (user_id) DO NOTHING;

CREATE TABLE IF NOT EXISTS trade_journal (
    id SERIAL PRIMARY KEY,
    pair TEXT NOT NULL,
    trade_type TEXT NOT NULL,
    lot NUMERIC(8, 2) NOT NULL,
    entry_price NUMERIC(14, 5),
    exit_price NUMERIC(14, 5),
    pnl NUMERIC(14, 2) NOT NULL,
    review TEXT,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS chat_history (
    id SERIAL PRIMARY KEY,
    sender TEXT NOT NULL,
    message TEXT NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW()
);
