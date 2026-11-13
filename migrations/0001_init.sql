CREATE TABLE IF NOT EXISTS courses (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    region_code TEXT,
    region TEXT
);

CREATE TABLE IF NOT EXISTS horses (
    id TEXT PRIMARY KEY,
    name TEXT,
    sex TEXT,
    age TEXT,
    sire_id TEXT,
    sire TEXT,
    dam_id TEXT,
    dam TEXT,
    damsire_id TEXT,
    damsire TEXT
);

CREATE TABLE IF NOT EXISTS people (
    id TEXT PRIMARY KEY,
    name TEXT
);

CREATE TABLE IF NOT EXISTS races (
    race_id TEXT PRIMARY KEY,
    date TEXT,
    region TEXT,
    course_id TEXT,
    course TEXT,
    off TEXT,
    off_dt TEXT,
    race_name TEXT,
    "type" TEXT,
    class TEXT,
    pattern TEXT,
    rating_band TEXT,
    age_band TEXT,
    sex_rest TEXT,
    dist TEXT,
    dist_y TEXT,
    dist_m TEXT,
    dist_f TEXT,
    going TEXT,
    jumps TEXT
);

CREATE TABLE IF NOT EXISTS runners (
    race_id TEXT NOT NULL REFERENCES races(race_id),
    horse_id TEXT NOT NULL REFERENCES horses(id),
    position TEXT,
    draw TEXT,
    number TEXT,
    sp TEXT,
    sp_dec TEXT,
    btn TEXT,
    ovr_btn TEXT,
    weight TEXT,
    weight_lbs TEXT,
    headgear TEXT,
    time TEXT,
    "or" TEXT,
    rpr TEXT,
    tsr TEXT,
    prize TEXT,
    jockey TEXT,
    jockey_id TEXT,
    trainer_id TEXT REFERENCES people(id),
    owner_id TEXT REFERENCES people(id),
    comment TEXT,
    silk_url TEXT,
    PRIMARY KEY (race_id, horse_id)
);

CREATE TABLE IF NOT EXISTS source_documents (
    endpoint TEXT NOT NULL,
    source_id TEXT NOT NULL,
    payload JSONB NOT NULL,
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (endpoint, source_id),
    UNIQUE (endpoint, source_id)
);
