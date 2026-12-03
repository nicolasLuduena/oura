use std::path::PathBuf;

use gasket::framework::*;
use serde::Deserialize;
use tokio::select;

use crate::framework::*;

fn breadcrumbs_to_data(crumbs: &Breadcrumbs) -> Vec<(u64, String)> {
    crumbs
        .points()
        .into_iter()
        .filter(|p| *p != Point::Origin)
        .map(|p| (p.index(), hex::encode(p.id())))
        .collect()
}

fn breadcrumbs_from_data(data: Vec<(u64, String)>, max: usize) -> Result<Breadcrumbs, Error> {
    let points: Vec<_> = data
        .into_iter()
        .map::<Result<_, Error>, _>(|(slot, hash)| {
            let hash = hex::decode(hash).map_err(Error::custom)?;
            Ok(Point::Specific(slot, hash))
        })
        .collect::<Result<_, _>>()?;

    Ok(Breadcrumbs::from_points(points, max))
}

pub enum Unit {
    Track(Point),
    Flush,
}

#[derive(Default)]
pub struct Worker {}

#[async_trait::async_trait(?Send)]
impl gasket::framework::Worker<Stage> for Worker {
    async fn bootstrap(_: &Stage) -> Result<Self, WorkerError> {
        Ok(Default::default())
    }

    async fn schedule(&mut self, stage: &mut Stage) -> Result<WorkSchedule<Unit>, WorkerError> {
        select! {
            msg = stage.track.recv() => {
                let msg = msg.or_panic()?;
                Ok(WorkSchedule::Unit(Unit::Track(msg.payload)))
            }
            msg = stage.flush.recv() => {
                msg.or_panic()?;
                Ok(WorkSchedule::Unit(Unit::Flush))
            }
        }
    }

    async fn execute(&mut self, unit: &Unit, stage: &mut Stage) -> Result<(), WorkerError> {
        match unit {
            Unit::Track(x) => stage.breadcrumbs.track(x.clone()),
            Unit::Flush => {
                let file = std::fs::File::options()
                    .write(true)
                    .create(true)
                    .append(false)
                    .truncate(true)
                    .open(&stage.path)
                    .or_panic()?;

                let data = breadcrumbs_to_data(&stage.breadcrumbs);
                serde_json::to_writer_pretty(&file, &data).or_panic()?;
            }
        }

        Ok(())
    }
}

#[derive(Stage)]
#[stage(name = "cursor", unit = "Unit", worker = "Worker")]
pub struct Stage {
    path: std::path::PathBuf,

    breadcrumbs: Breadcrumbs,

    pub track: gasket::messaging::InputPort<Point>,

    pub flush: gasket::messaging::TimerPort,

    #[metric]
    tracked_slot: gasket::metrics::Gauge,

    #[metric]
    flush_count: gasket::metrics::Counter,
}

const DEFAULT_MAX_BREADCRUMBS: usize = 10;
const DEFAULT_FLUSH_INTERVAL: usize = 10;

#[derive(Default, Debug, Deserialize)]
pub struct Config {
    pub path: Option<PathBuf>,
    pub max_breadcrumbs: Option<usize>,
    pub flush_interval: Option<u64>,
}

impl Config {
    fn define_path(&self) -> Result<PathBuf, Error> {
        let path = self.path.clone();

        let path = match path {
            Some(x) => x,
            None => std::env::current_dir()
                .map_err(Error::custom)?
                .join("cursor.json"),
        };

        Ok(path)
    }

    pub fn initial_load(&self) -> Result<Breadcrumbs, Error> {
        let path = self.define_path()?;

        let max_breadcrumbs = self.max_breadcrumbs.unwrap_or(DEFAULT_MAX_BREADCRUMBS);

        if path.is_file() {
            let file = std::fs::File::open(&path).map_err(|err| Error::Custom(err.to_string()))?;
            let data: Vec<(u64, String)> = serde_json::from_reader(&file).map_err(Error::custom)?;
            let crumbs = breadcrumbs_from_data(data, max_breadcrumbs)?;

            Ok(crumbs)
        } else {
            Ok(Breadcrumbs::new(max_breadcrumbs))
        }
    }

    pub fn bootstrapper(self, ctx: &Context) -> Result<Stage, Error> {
        let flush_interval = self.flush_interval.unwrap_or(DEFAULT_FLUSH_INTERVAL as u64);

        let stage = Stage {
            path: self.define_path()?,
            breadcrumbs: ctx.breadcrumbs.clone(),
            tracked_slot: Default::default(),
            flush_count: Default::default(),
            track: Default::default(),
            flush: gasket::messaging::TimerPort::from_secs(flush_interval),
        };

        Ok(stage)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A cursor file as Oura has always written it: newest point first, each
    /// one a slot and a hex hash.
    const SAVED: &str = r#"[
  [
    149077346,
    "b8f8f6b4d7b0f8a0b2f45c1e7e8b5c4bb1d7a2b5b2a9e8d2a4c6c1d5b3e7f9a1"
  ],
  [
    149077320,
    "5ec7ef6a3f1e2a9c2b7d9d1e5a2b5f8c6d3e4a1b9c7d2e8f0a3b6c5d4e1f2a9b"
  ]
]"#;

    fn config_for(path: &std::path::Path) -> Config {
        Config {
            path: Some(path.to_path_buf()),
            ..Default::default()
        }
    }

    #[test]
    fn loads_a_cursor_file_written_by_earlier_versions() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cursor.json");
        std::fs::write(&path, SAVED).unwrap();

        let crumbs = config_for(&path).initial_load().unwrap();

        let points = crumbs.points();
        assert_eq!(points.len(), 2);
        assert_eq!(points[0].index(), 149077346);
        assert_eq!(
            hex::encode(points[0].id()),
            "b8f8f6b4d7b0f8a0b2f45c1e7e8b5c4bb1d7a2b5b2a9e8d2a4c6c1d5b3e7f9a1"
        );
        assert_eq!(points[1].index(), 149077320);
    }

    #[test]
    fn writes_the_same_format_it_reads() {
        let data: Vec<(u64, String)> = serde_json::from_str(SAVED).unwrap();
        let crumbs = breadcrumbs_from_data(data, 10).unwrap();

        let written = serde_json::to_string_pretty(&breadcrumbs_to_data(&crumbs)).unwrap();

        assert_eq!(written, SAVED);
    }

    #[test]
    fn origin_is_not_written() {
        let mut crumbs = Breadcrumbs::new(10);
        crumbs.track(Point::Origin);
        crumbs.track(Point::Specific(10, vec![0xab]));

        assert_eq!(breadcrumbs_to_data(&crumbs), vec![(10, String::from("ab"))]);
    }
}
