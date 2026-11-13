use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use reqwest::{Client, StatusCode};
use serde::{Deserialize, Deserializer};
use serde_json::Value;
use sqlx::{PgPool, postgres::PgPoolOptions, types::time::OffsetDateTime};
use tracing::{info, warn};

const BASE_URL: &str = "https://api.theracingapi.com";
const PAGE_LIMIT: u64 = 50;
const MIN_REQUEST_INTERVAL: Duration = Duration::from_millis(500);

#[derive(Parser, Debug)]
#[command(name = "racing-importer", about = "Horse-racing data importer")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Import courses from The Racing API
    Courses,
    /// Import race results for a single day
    Results {
        /// Date in YYYY-MM-DD format (defaults to yesterday UTC)
        #[arg(long)]
        date: Option<String>,
    },
}

struct Config {
    username: String,
    password: String,
    database_url: String,
}

impl Config {
    fn from_env() -> Result<Self> {
        let _ = dotenvy::dotenv();

        let username = Self::require_var("RACING_API_USERNAME")?;
        let password = Self::require_var("RACING_API_PASSWORD")?;
        let database_url = Self::require_var("DATABASE_URL")?;

        Ok(Self {
            username,
            password,
            database_url,
        })
    }

    fn require_var(name: &str) -> Result<String> {
        match std::env::var(name) {
            Ok(val) if !val.trim().is_empty() => Ok(val),
            _ => bail!("Missing or empty required environment variable: {name}"),
        }
    }
}

#[derive(Default, Debug, Clone, Copy)]
struct TableStats {
    fetched: u64,
    inserted: u64,
    updated: u64,
}

impl TableStats {
    fn record_upsert(&mut self, inserted: bool) {
        if inserted {
            self.inserted += 1;
        } else {
            self.updated += 1;
        }
    }
}

struct RateLimitedClient {
    client: Client,
    username: String,
    password: String,
    last_request: Option<Instant>,
}

impl RateLimitedClient {
    fn new(username: String, password: String) -> Result<Self> {
        let client = Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .context("Failed to build HTTP client")?;
        Ok(Self {
            client,
            username,
            password,
            last_request: None,
        })
    }

    async fn get(&mut self, path_and_query: &str) -> Result<(StatusCode, Option<Value>)> {
        if let Some(last) = self.last_request {
            let elapsed = last.elapsed();
            if elapsed < MIN_REQUEST_INTERVAL {
                tokio::time::sleep(MIN_REQUEST_INTERVAL - elapsed).await;
            }
        }
        let url = format!("{BASE_URL}{path_and_query}");
        let response = self
            .client
            .get(&url)
            .basic_auth(&self.username, Some(&self.password))
            .send()
            .await
            .with_context(|| format!("HTTP GET failed for {path_and_query}"))?;
        self.last_request = Some(Instant::now());

        let status = response.status();
        if status == StatusCode::OK {
            let body: Value = response
                .json()
                .await
                .with_context(|| format!("Failed to decode JSON from {path_and_query}"))?;
            Ok((status, Some(body)))
        } else {
            Ok((status, None))
        }
    }
}

fn deserialize_opt_string<'de, D>(deserializer: D) -> std::result::Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    let val = Option::<Value>::deserialize(deserializer)?;
    Ok(match val {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s),
        Some(Value::Number(n)) => Some(n.to_string()),
        Some(Value::Bool(b)) => Some(b.to_string()),
        Some(other) => Some(other.to_string()),
    })
}

fn non_empty(opt: &Option<String>) -> Option<&str> {
    opt.as_deref().map(str::trim).filter(|s| !s.is_empty())
}

#[derive(Debug, Deserialize)]
struct CoursesPage {
    #[serde(default)]
    courses: Vec<Value>,
    total: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct Course {
    id: String,
    #[serde(rename = "course")]
    name: String,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    region_code: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    region: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ResultsPage {
    #[serde(default)]
    results: Vec<Value>,
    total: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct RaceResult {
    race_id: String,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    date: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    region: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    course: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    course_id: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    off: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    off_dt: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    race_name: Option<String>,
    #[serde(rename = "type", default, deserialize_with = "deserialize_opt_string")]
    race_type: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    class: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    pattern: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    rating_band: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    age_band: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    sex_rest: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    dist: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    dist_y: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    dist_m: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    dist_f: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    going: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    jumps: Option<String>,
    #[serde(default)]
    runners: Vec<Runner>,
}

#[derive(Debug, Deserialize)]
struct Runner {
    horse_id: String,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    horse: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    position: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    draw: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    number: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    sp: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    sp_dec: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    btn: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    ovr_btn: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    age: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    sex: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    weight: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    weight_lbs: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    headgear: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    time: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    or: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    rpr: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    tsr: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    prize: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    jockey: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    jockey_id: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    trainer: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    trainer_id: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    owner: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    owner_id: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    sire: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    sire_id: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    dam: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    dam_id: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    damsire: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    damsire_id: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    comment: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string")]
    silk_url: Option<String>,
}

async fn upsert_source_document(
    pool: &PgPool,
    endpoint: &str,
    source_id: &str,
    payload: &Value,
) -> Result<bool> {
    let inserted: bool = sqlx::query_scalar(
        r#"
        INSERT INTO source_documents (endpoint, source_id, payload, fetched_at)
        VALUES ($1, $2, $3, NOW())
        ON CONFLICT (endpoint, source_id) DO UPDATE SET
            payload = EXCLUDED.payload,
            fetched_at = NOW()
        RETURNING (xmax = 0)
        "#,
    )
    .bind(endpoint)
    .bind(source_id)
    .bind(payload)
    .fetch_one(pool)
    .await?;

    Ok(inserted)
}

async fn import_courses(pool: &PgPool, api: &mut RateLimitedClient) -> Result<()> {
    let mut skip: u64 = 0;
    let mut course_stats = TableStats::default();
    let mut doc_stats = TableStats::default();

    loop {
        let path = format!("/v1/courses?limit={PAGE_LIMIT}&skip={skip}");
        let (status, body) = api.get(&path).await?;
        if status != StatusCode::OK {
            bail!("GET {path} returned status {status}");
        }

        let value = body.context("Expected JSON body for courses")?;
        let page: CoursesPage =
            serde_json::from_value(value).context("Failed to parse courses page")?;

        if page.courses.is_empty() {
            break;
        }

        let page_len = page.courses.len() as u64;
        course_stats.fetched += page_len;
        doc_stats.fetched += page_len;

        for raw_course in page.courses {
            let course: Course = serde_json::from_value(raw_course.clone())
                .context("Failed to deserialize course item")?;

            let doc_inserted =
                upsert_source_document(pool, "/v1/courses", &course.id, &raw_course).await?;
            doc_stats.record_upsert(doc_inserted);

            let inserted: bool = sqlx::query_scalar(
                r#"
                INSERT INTO courses (id, name, region_code, region)
                VALUES ($1, $2, $3, $4)
                ON CONFLICT (id) DO UPDATE SET
                    name = EXCLUDED.name,
                    region_code = EXCLUDED.region_code,
                    region = EXCLUDED.region
                RETURNING (xmax = 0)
                "#,
            )
            .bind(&course.id)
            .bind(&course.name)
            .bind(&course.region_code)
            .bind(&course.region)
            .fetch_one(pool)
            .await?;

            course_stats.record_upsert(inserted);
        }

        skip += page_len.max(PAGE_LIMIT);
        if let Some(total) = page.total
            && skip >= total
        {
            break;
        }
    }

    info!(
        fetched = course_stats.fetched,
        inserted = course_stats.inserted,
        updated = course_stats.updated,
        source_documents_inserted = doc_stats.inserted,
        source_documents_updated = doc_stats.updated,
        "Completed courses import"
    );

    Ok(())
}

fn yesterday_utc_string() -> String {
    let yesterday = (OffsetDateTime::now_utc() - Duration::from_secs(86_400)).date();
    format!(
        "{:04}-{:02}-{:02}",
        yesterday.year(),
        yesterday.month() as u8,
        yesterday.day()
    )
}

enum ResultsEndpoint {
    Dated { date: String },
    Today,
    TodayFree,
}

impl ResultsEndpoint {
    fn base_path(&self) -> &'static str {
        match self {
            ResultsEndpoint::Dated { .. } => "/v1/results",
            ResultsEndpoint::Today => "/v1/results/today",
            ResultsEndpoint::TodayFree => "/v1/results/today/free",
        }
    }

    fn format_query(&self, limit: u64, skip: u64) -> String {
        match self {
            ResultsEndpoint::Dated { date } => {
                format!(
                    "/v1/results?start_date={date}&end_date={date}&limit={limit}&skip={skip}"
                )
            }
            ResultsEndpoint::Today => format!("/v1/results/today?limit={limit}&skip={skip}"),
            ResultsEndpoint::TodayFree => {
                format!("/v1/results/today/free?limit={limit}&skip={skip}")
            }
        }
    }
}

async fn import_results(
    pool: &PgPool,
    api: &mut RateLimitedClient,
    date_opt: Option<String>,
) -> Result<()> {
    let date = date_opt.unwrap_or_else(yesterday_utc_string);
    let candidates = [
        ResultsEndpoint::Dated { date: date.clone() },
        ResultsEndpoint::Today,
        ResultsEndpoint::TodayFree,
    ];

    let mut chosen: Option<(ResultsEndpoint, Value)> = None;
    let mut statuses = Vec::new();

    for candidate in candidates {
        let query = candidate.format_query(PAGE_LIMIT, 0);
        let (status, body) = api.get(&query).await?;
        info!(
            endpoint = candidate.base_path(),
            status = status.as_u16(),
            "Probed results endpoint"
        );
        statuses.push((candidate.base_path(), status));
        if status == StatusCode::OK
            && let Some(val) = body
        {
            chosen = Some((candidate, val));
            break;
        }
    }

    let Some((endpoint, first_body)) = chosen else {
        let summary = statuses
            .iter()
            .map(|(ep, st)| format!("{ep} -> {}", st.as_u16()))
            .collect::<Vec<_>>()
            .join(", ");
        warn!(
            endpoints = %summary,
            "No results endpoint returned 200 OK"
        );
        return Ok(());
    };

    let mut race_stats = TableStats::default();
    let mut runner_stats = TableStats::default();
    let mut horse_stats = TableStats::default();
    let mut people_stats = TableStats::default();
    let mut doc_stats = TableStats::default();

    let mut skip: u64 = 0;
    let mut current_body = Some(first_body);

    loop {
        let value = match current_body.take() {
            Some(v) => v,
            None => {
                let query = endpoint.format_query(PAGE_LIMIT, skip);
                let (status, body) = api.get(&query).await?;
                if status != StatusCode::OK {
                    bail!("GET {query} returned status {status}");
                }
                body.context("Expected JSON body for results page")?
            }
        };

        let page: ResultsPage =
            serde_json::from_value(value).context("Failed to parse results page")?;

        if page.results.is_empty() {
            break;
        }

        let page_len = page.results.len() as u64;
        race_stats.fetched += page_len;
        doc_stats.fetched += page_len;

        for raw_race in page.results {
            let race: RaceResult = serde_json::from_value(raw_race.clone())
                .context("Failed to deserialize race result")?;

            let doc_inserted =
                upsert_source_document(pool, endpoint.base_path(), &race.race_id, &raw_race)
                    .await?;
            doc_stats.record_upsert(doc_inserted);

            let race_inserted: bool = sqlx::query_scalar(
                r#"
                INSERT INTO races (
                    race_id, date, region, course_id, course, off, off_dt,
                    race_name, "type", class, pattern, rating_band, age_band,
                    sex_rest, dist, dist_y, dist_m, dist_f, going, jumps
                )
                VALUES (
                    $1, $2, $3, $4, $5, $6, $7,
                    $8, $9, $10, $11, $12, $13,
                    $14, $15, $16, $17, $18, $19, $20
                )
                ON CONFLICT (race_id) DO UPDATE SET
                    date = EXCLUDED.date,
                    region = EXCLUDED.region,
                    course_id = EXCLUDED.course_id,
                    course = EXCLUDED.course,
                    off = EXCLUDED.off,
                    off_dt = EXCLUDED.off_dt,
                    race_name = EXCLUDED.race_name,
                    "type" = EXCLUDED."type",
                    class = EXCLUDED.class,
                    pattern = EXCLUDED.pattern,
                    rating_band = EXCLUDED.rating_band,
                    age_band = EXCLUDED.age_band,
                    sex_rest = EXCLUDED.sex_rest,
                    dist = EXCLUDED.dist,
                    dist_y = EXCLUDED.dist_y,
                    dist_m = EXCLUDED.dist_m,
                    dist_f = EXCLUDED.dist_f,
                    going = EXCLUDED.going,
                    jumps = EXCLUDED.jumps
                RETURNING (xmax = 0)
                "#,
            )
            .bind(&race.race_id)
            .bind(&race.date)
            .bind(&race.region)
            .bind(&race.course_id)
            .bind(&race.course)
            .bind(&race.off)
            .bind(&race.off_dt)
            .bind(&race.race_name)
            .bind(&race.race_type)
            .bind(&race.class)
            .bind(&race.pattern)
            .bind(&race.rating_band)
            .bind(&race.age_band)
            .bind(&race.sex_rest)
            .bind(&race.dist)
            .bind(&race.dist_y)
            .bind(&race.dist_m)
            .bind(&race.dist_f)
            .bind(&race.going)
            .bind(&race.jumps)
            .fetch_one(pool)
            .await?;
            race_stats.record_upsert(race_inserted);

            for runner in race.runners {
                if runner.horse_id.trim().is_empty() {
                    continue;
                }

                horse_stats.fetched += 1;
                let horse_inserted: bool = sqlx::query_scalar(
                    r#"
                    INSERT INTO horses (
                        id, name, sex, age, sire_id, sire, dam_id, dam, damsire_id, damsire
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                    ON CONFLICT (id) DO UPDATE SET
                        name = EXCLUDED.name,
                        sex = EXCLUDED.sex,
                        age = EXCLUDED.age,
                        sire_id = EXCLUDED.sire_id,
                        sire = EXCLUDED.sire,
                        dam_id = EXCLUDED.dam_id,
                        dam = EXCLUDED.dam,
                        damsire_id = EXCLUDED.damsire_id,
                        damsire = EXCLUDED.damsire
                    RETURNING (xmax = 0)
                    "#,
                )
                .bind(&runner.horse_id)
                .bind(&runner.horse)
                .bind(&runner.sex)
                .bind(&runner.age)
                .bind(&runner.sire_id)
                .bind(&runner.sire)
                .bind(&runner.dam_id)
                .bind(&runner.dam)
                .bind(&runner.damsire_id)
                .bind(&runner.damsire)
                .fetch_one(pool)
                .await?;
                horse_stats.record_upsert(horse_inserted);

                let trainer_id = non_empty(&runner.trainer_id).map(str::to_owned);
                if let Some(ref tid) = trainer_id {
                    people_stats.fetched += 1;
                    let trainer_inserted: bool = sqlx::query_scalar(
                        r#"
                        INSERT INTO people (id, name)
                        VALUES ($1, $2)
                        ON CONFLICT (id) DO UPDATE SET
                            name = EXCLUDED.name
                        RETURNING (xmax = 0)
                        "#,
                    )
                    .bind(tid)
                    .bind(&runner.trainer)
                    .fetch_one(pool)
                    .await?;
                    people_stats.record_upsert(trainer_inserted);
                }

                let owner_id = non_empty(&runner.owner_id).map(str::to_owned);
                if let Some(ref oid) = owner_id {
                    people_stats.fetched += 1;
                    let owner_inserted: bool = sqlx::query_scalar(
                        r#"
                        INSERT INTO people (id, name)
                        VALUES ($1, $2)
                        ON CONFLICT (id) DO UPDATE SET
                            name = EXCLUDED.name
                        RETURNING (xmax = 0)
                        "#,
                    )
                    .bind(oid)
                    .bind(&runner.owner)
                    .fetch_one(pool)
                    .await?;
                    people_stats.record_upsert(owner_inserted);
                }

                runner_stats.fetched += 1;
                let runner_inserted: bool = sqlx::query_scalar(
                    r#"
                    INSERT INTO runners (
                        race_id, horse_id, position, draw, number, sp, sp_dec,
                        btn, ovr_btn, weight, weight_lbs, headgear, time, "or",
                        rpr, tsr, prize, jockey, jockey_id, trainer_id, owner_id,
                        comment, silk_url
                    )
                    VALUES (
                        $1, $2, $3, $4, $5, $6, $7,
                        $8, $9, $10, $11, $12, $13, $14,
                        $15, $16, $17, $18, $19, $20, $21,
                        $22, $23
                    )
                    ON CONFLICT (race_id, horse_id) DO UPDATE SET
                        position = EXCLUDED.position,
                        draw = EXCLUDED.draw,
                        number = EXCLUDED.number,
                        sp = EXCLUDED.sp,
                        sp_dec = EXCLUDED.sp_dec,
                        btn = EXCLUDED.btn,
                        ovr_btn = EXCLUDED.ovr_btn,
                        weight = EXCLUDED.weight,
                        weight_lbs = EXCLUDED.weight_lbs,
                        headgear = EXCLUDED.headgear,
                        time = EXCLUDED.time,
                        "or" = EXCLUDED."or",
                        rpr = EXCLUDED.rpr,
                        tsr = EXCLUDED.tsr,
                        prize = EXCLUDED.prize,
                        jockey = EXCLUDED.jockey,
                        jockey_id = EXCLUDED.jockey_id,
                        trainer_id = EXCLUDED.trainer_id,
                        owner_id = EXCLUDED.owner_id,
                        comment = EXCLUDED.comment,
                        silk_url = EXCLUDED.silk_url
                    RETURNING (xmax = 0)
                    "#,
                )
                .bind(&race.race_id)
                .bind(&runner.horse_id)
                .bind(&runner.position)
                .bind(&runner.draw)
                .bind(&runner.number)
                .bind(&runner.sp)
                .bind(&runner.sp_dec)
                .bind(&runner.btn)
                .bind(&runner.ovr_btn)
                .bind(&runner.weight)
                .bind(&runner.weight_lbs)
                .bind(&runner.headgear)
                .bind(&runner.time)
                .bind(&runner.or)
                .bind(&runner.rpr)
                .bind(&runner.tsr)
                .bind(&runner.prize)
                .bind(&runner.jockey)
                .bind(&runner.jockey_id)
                .bind(&trainer_id)
                .bind(&owner_id)
                .bind(&runner.comment)
                .bind(&runner.silk_url)
                .fetch_one(pool)
                .await?;
                runner_stats.record_upsert(runner_inserted);
            }
        }

        skip += page_len.max(PAGE_LIMIT);
        if let Some(total) = page.total
            && skip >= total
        {
            break;
        }
    }

    info!(
        endpoint = endpoint.base_path(),
        races_fetched = race_stats.fetched,
        races_inserted = race_stats.inserted,
        races_updated = race_stats.updated,
        runners_fetched = runner_stats.fetched,
        runners_inserted = runner_stats.inserted,
        runners_updated = runner_stats.updated,
        horses_fetched = horse_stats.fetched,
        horses_inserted = horse_stats.inserted,
        horses_updated = horse_stats.updated,
        people_fetched = people_stats.fetched,
        people_inserted = people_stats.inserted,
        people_updated = people_stats.updated,
        source_documents_inserted = doc_stats.inserted,
        source_documents_updated = doc_stats.updated,
        "Completed results import"
    );

    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    let config = Config::from_env()?;

    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&config.database_url)
        .await
        .context("Failed to connect to Postgres database")?;

    sqlx::migrate!("./migrations")
        .run(&pool)
        .await
        .context("Failed to run database migrations")?;

    let mut api = RateLimitedClient::new(config.username, config.password)?;

    match cli.command {
        Command::Courses => import_courses(&pool, &mut api).await?,
        Command::Results { date } => import_results(&pool, &mut api, date).await?,
    }

    Ok(())
}
