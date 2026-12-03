//! Conversions between Oura's [`Point`] and the one Pallas uses on the wire.
//!
//! Cardano sources talk to nodes and read files through Pallas. They convert
//! here, at their edge, so nothing past the source sees the Pallas type.

use pallas::network::miniprotocols::Point as PallasPoint;

use crate::framework::Point;

impl From<PallasPoint> for Point {
    fn from(value: PallasPoint) -> Self {
        match value {
            PallasPoint::Origin => Point::Origin,
            PallasPoint::Specific(slot, hash) => Point::Specific(slot, hash),
        }
    }
}

impl From<Point> for PallasPoint {
    fn from(value: Point) -> Self {
        match value {
            Point::Origin => PallasPoint::Origin,
            Point::Specific(slot, hash) => PallasPoint::Specific(slot, hash),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_both_ways_without_loss() {
        let ours = Point::Specific(42, vec![0xab, 0xcd]);
        let theirs = PallasPoint::Specific(42, vec![0xab, 0xcd]);

        assert_eq!(PallasPoint::from(ours.clone()), theirs);
        assert_eq!(Point::from(theirs), ours);

        assert_eq!(PallasPoint::from(Point::Origin), PallasPoint::Origin);
        assert_eq!(Point::from(PallasPoint::Origin), Point::Origin);
    }
}
