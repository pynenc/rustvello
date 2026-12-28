//! Timeline data container with computed layout.

use super::bounds::TimelineBounds;
use super::config::TimelineConfig;
use super::lane::LaneGroup;
use super::models::StatusLine;
use super::rate_waits::RateWaitBand;

/// The assembled timeline data ready for rendering.
#[derive(Debug)]
pub struct TimelineData {
    pub config: TimelineConfig,
    pub bounds: TimelineBounds,
    pub groups: Vec<LaneGroup>,
    /// Cross-lane connecting lines (absolute Y coordinates).
    pub global_lines: Vec<StatusLine>,
    /// Waits for a rate limit, above the groups.
    pub rate_waits: RateWaitBand,
    /// Total computed SVG height.
    pub total_height: f64,
}

impl TimelineData {
    /// The band of rate waits stands above the groups.
    pub fn with_rate_waits(
        config: TimelineConfig,
        bounds: TimelineBounds,
        mut groups: Vec<LaneGroup>,
        rate_waits: RateWaitBand,
    ) -> Self {
        let first_y = config.top_margin + rate_waits.height();
        let total_height = Self::compute_layout(&config, &mut groups, first_y);
        Self {
            config,
            bounds,
            groups,
            global_lines: Vec::new(),
            rate_waits,
            total_height,
        }
    }

    /// Compute Y positions for all lane groups, returning total SVG height.
    fn compute_layout(config: &TimelineConfig, groups: &mut [LaneGroup], first_y: f64) -> f64 {
        let mut y = first_y;
        let group_spacing = (config.lane_padding + 4.0).max(5.0);

        for group in groups.iter_mut() {
            group.compute_height(config.lane_height, config.lane_padding);
            group.y_start = y;
            group.layout_lanes(config.lane_height, config.lane_padding);
            y += group.height + group_spacing;
        }

        y + config.bottom_margin
    }
}
