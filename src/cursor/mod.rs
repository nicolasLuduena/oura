use gasket::{messaging::InputPort, runtime::Tether};
use serde::Deserialize;

use crate::framework::*;

pub mod file;
pub mod memory;

#[cfg(feature = "redis")]
mod redis;

/// The points a cursor keeps, as the format every cursor store writes: newest
/// first, each a number and its id bytes in hex. `Origin` is not written.
pub(crate) fn breadcrumbs_to_data(crumbs: &Breadcrumbs) -> Vec<(u64, String)> {
    crumbs
        .points()
        .into_iter()
        .filter(|p| *p != Point::Origin)
        .map(|p| (p.index(), hex::encode(p.id())))
        .collect()
}

/// The points a store holds, read back into breadcrumbs keeping the highest
/// `max`.
pub(crate) fn breadcrumbs_from_data(
    mut data: Vec<(u64, String)>,
    max: usize,
) -> Result<Breadcrumbs, Error> {
    // stores write newest first, so keeping the first `max` keeps the newest.
    data.truncate(max);

    let points: Vec<_> = data
        .into_iter()
        .map::<Result<_, Error>, _>(|(slot, hash)| {
            let hash = hex::decode(hash).map_err(Error::custom)?;
            Ok(Point::Specific(slot, hash))
        })
        .collect::<Result<_, _>>()?;

    Ok(Breadcrumbs::from_points(points, max))
}

pub type MaxBreadcrums = usize;

pub enum Bootstrapper {
    Memory(memory::Stage),
    File(file::Stage),

    #[cfg(feature = "redis")]
    Redis(redis::Stage),
}

impl Bootstrapper {
    pub fn borrow_track(&mut self) -> &mut InputPort<Point> {
        match self {
            Bootstrapper::Memory(x) => &mut x.track,
            Bootstrapper::File(x) => &mut x.track,

            #[cfg(feature = "redis")]
            Bootstrapper::Redis(x) => &mut x.track,
        }
    }

    pub fn spawn(self, policy: gasket::runtime::Policy) -> Tether {
        match self {
            Bootstrapper::Memory(x) => gasket::runtime::spawn_stage(x, policy),
            Bootstrapper::File(x) => gasket::runtime::spawn_stage(x, policy),

            #[cfg(feature = "redis")]
            Bootstrapper::Redis(x) => gasket::runtime::spawn_stage(x, policy),
        }
    }
}

#[derive(Deserialize)]
#[serde(tag = "type")]
pub enum Config {
    Memory(memory::Config),
    File(file::Config),

    #[cfg(feature = "redis")]
    Redis(redis::Config),
}

impl Config {
    pub fn initial_load(&self) -> Result<Breadcrumbs, Error> {
        match self {
            Config::Memory(x) => x.initial_load(),
            Config::File(x) => x.initial_load(),

            #[cfg(feature = "redis")]
            Config::Redis(x) => x.initial_load(),
        }
    }

    pub fn bootstrapper(self, ctx: &Context) -> Result<Bootstrapper, Error> {
        match self {
            Config::Memory(c) => Ok(Bootstrapper::Memory(c.bootstrapper(ctx)?)),
            Config::File(c) => Ok(Bootstrapper::File(c.bootstrapper(ctx)?)),

            #[cfg(feature = "redis")]
            Config::Redis(c) => Ok(Bootstrapper::Redis(c.bootstrapper(ctx)?)),
        }
    }
}

impl Default for Config {
    fn default() -> Self {
        Config::Memory(memory::Config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A cursor as Oura has always written it: newest point first, each one a
    /// number and a hex id. The file and Redis cursors both read this shape.
    pub(super) const SAVED: &str = r#"[
  [
    149077346,
    "b8f8f6b4d7b0f8a0b2f45c1e7e8b5c4bb1d7a2b5b2a9e8d2a4c6c1d5b3e7f9a1"
  ],
  [
    149077320,
    "5ec7ef6a3f1e2a9c2b7d9d1e5a2b5f8c6d3e4a1b9c7d2e8f0a3b6c5d4e1f2a9b"
  ]
]"#;

    pub(super) fn assert_saved_points(points: &[Point]) {
        assert_eq!(points.len(), 2);
        assert_eq!(points[0].index(), 149077346);
        assert_eq!(
            hex::encode(points[0].id()),
            "b8f8f6b4d7b0f8a0b2f45c1e7e8b5c4bb1d7a2b5b2a9e8d2a4c6c1d5b3e7f9a1"
        );
        assert_eq!(points[1].index(), 149077320);
    }

    #[test]
    fn a_saved_cursor_reads_back() {
        let data: Vec<(u64, String)> = serde_json::from_str(SAVED).unwrap();
        let crumbs = breadcrumbs_from_data(data, 10).unwrap();

        assert_saved_points(&crumbs.points());
    }

    #[test]
    fn loading_keeps_only_the_newest_max_points() {
        let data = vec![
            (30, String::from("cc")),
            (20, String::from("bb")),
            (10, String::from("aa")),
        ];

        let crumbs = breadcrumbs_from_data(data, 2).unwrap();
        let points = crumbs.points();

        assert_eq!(
            points,
            vec![
                Point::Specific(30, vec![0xcc]),
                Point::Specific(20, vec![0xbb]),
            ]
        );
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

    #[test]
    fn a_hash_that_is_not_hex_is_refused() {
        let data = vec![(7, String::from("not hex"))];

        assert!(breadcrumbs_from_data(data, 10).is_err());
    }
}
