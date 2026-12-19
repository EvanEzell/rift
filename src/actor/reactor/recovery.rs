//! Automatic snapshots. Only the reactor observes the live model; one ordered
//! writer validates, rotates and syncs files without blocking window navigation.
use std::io;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use crossbeam_channel::{Sender, bounded};
use tracing::warn;

use super::{LayoutEngine, Reactor};
use crate::common::config::recovery_file;

struct Save {
    contents: String,
    reply: Option<Sender<io::Result<()>>>,
}

fn writer(path: PathBuf) -> io::Result<Sender<Save>> {
    let (tx, rx) = bounded::<Save>(1);
    std::thread::Builder::new().name("rift-autosave".into()).spawn(move || {
        for save in rx {
            let result = LayoutEngine::write_layout(&path, &save.contents, true);
            if let Err(error) = &result {
                warn!(%error, "Could not save recovery snapshot");
            }
            if let Some(reply) = save.reply {
                let _ = reply.send(result);
            }
        }
    })?;
    Ok(tx)
}

#[derive(Default)]
pub(super) struct Recovery {
    pub(super) deadline: Option<Instant>,
    writer: Option<Sender<Save>>,
    first_save: Option<Instant>,
}

impl Recovery {
    fn submit(&mut self, contents: String, flush: bool) -> io::Result<()> {
        if self.writer.is_none() {
            self.writer = Some(writer(recovery_file())?);
        }
        let writer = self.writer.as_ref().unwrap();
        if flush {
            // Final saves share the FIFO with autosaves: an older job must never
            // finish after the restart snapshot and overwrite the newer state.
            let (tx, rx) = bounded(1);
            let limit = Duration::from_secs(3);
            writer.send_timeout(Save { contents, reply: Some(tx) }, limit)
                .map_err(|_| io::Error::other("recovery writer unavailable"))?;
            rx.recv_timeout(limit).map_err(|_| io::Error::other("recovery save timed out"))?
        } else {
            writer.try_send(Save { contents, reply: None })
                .map_err(|_| io::Error::other("recovery writer busy"))
        }
    }
}

impl Reactor {
    pub(super) fn schedule_recovery(&mut self, now: Instant) {
        let settings = self.config.settings.recovery;
        if !settings.enabled || self.one_space {
            self.recovery.deadline = None;
            return;
        }
        // Display discovery precedes the application inventory at login.
        let first = *self.recovery.first_save.get_or_insert(now + Duration::from_secs(2));
        self.recovery.deadline = Some(first.max(now + Duration::from_millis(settings.autosave_delay_ms)));
    }

    pub(super) fn note_user_input(&mut self) {
        self.suppress_auto_workspace_switch_until_input = false;
        self.layout_manager.layout_engine.cancel_startup_focus();
    }

    pub(super) fn resume_startup_focus(&mut self, changes: &mut super::Changes) {
        if !self.layout_manager.layout_engine.has_startup_focus()
            || self.refreshes_blocked() || self.is_mission_control_active()
            || !self.space_state.membership_complete || self.apps.is_empty()
        {
            return;
        }
        let Some((space, window)) = self.layout_manager.layout_engine.take_startup_focus() else {
            return;
        };
        if !self.is_space_active(space) {
            return;
        }
        if let Some(window) = window {
            if self.layout_focus_space(window) != Some(space) {
                return;
            }
            self.activate_display_context(changes, space);
            self.layout_manager.layout_engine.commit_workspace_focus(
                &mut self.windows, space, Some(window),
            );
            self.stage_layout_focus(changes, Vec::new(), window, super::Quiet::Yes);
        } else if self.layout_manager.layout_engine.workspaces()
            .windows_in_active_workspace(&self.windows, space).is_empty()
        {
            self.activate_display_context(changes, space);
            changes.desktop_focus = Some(space);
        }
    }

    fn recovery_ready(&self) -> bool {
        self.startup_ready.is_none()
            && !self.layout_manager.layout_engine.waiting_for_recovery(|space| self.is_space_active(space))
            && !self.active_spaces.is_empty()
            && !self.apps.is_empty()
            && !self.refreshes_blocked()
            && self.space_state.membership_complete
            && self.pending_space_change.is_none()
            && !self.is_mission_control_active()
            && !self.is_in_drag()
            && self.viewport_gesture.is_none()
            && self.window_inventory_manager.in_flight.is_empty()
            && self.window_inventory_manager.pending.is_empty()
    }

    pub(super) fn autosave_if_due(&mut self, now: Instant) {
        if !self.recovery.deadline.is_some_and(|deadline| now >= deadline) {
            return;
        }
        self.recovery.deadline = None;
        if !self.config.settings.recovery.enabled || self.one_space {
            return;
        }
        if !self.recovery_ready() {
            self.recovery.deadline = Some(now + Duration::from_secs(1));
            return;
        }
        if let Err(error) = self.save_recovery(false) {
            warn!(%error, "Deferring automatic layout save");
            self.recovery.deadline = Some(now + Duration::from_secs(2));
        }
    }

    pub(crate) fn prepare_shutdown(&mut self, restart: bool) -> io::Result<()> {
        if self.config.settings.recovery.enabled && !self.one_space {
            self.save_recovery(true)?;
            self.recovery.deadline = None;
            if restart && self.config.settings.recovery.restore_on_startup {
                crate::sys::window_recovery::mark_restart()?;
            }
        }
        Ok(())
    }

    pub(super) fn save_recovery(&mut self, flush: bool) -> io::Result<()> {
        if !self.config.settings.recovery.enabled || self.one_space {
            return Ok(());
        }
        if !self.recovery_ready() {
            return Err(io::Error::other("display or window inventory is not settled"));
        }
        let contents = self.layout_manager.layout_engine.capture_layout(
            &self.windows,
            self.active_display_space(),
        )?;
        self.recovery.submit(contents, flush)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::actor::reactor::testing::*;
    use crate::sys::screen::SpaceId;
    use objc2_core_foundation::{CGPoint, CGRect, CGSize};

    #[test]
    fn recovery_config_is_opt_in_and_rejects_unsafe_timer_values() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("config.toml");
        for (delay, valid) in [(0, false), (500, true), (60_001, false)] {
            std::fs::write(&config, format!(
                "[settings.recovery]\nenabled = true\nautosave_delay_ms = {delay}\n[keys]\n"
            )).unwrap();
            let cfg = crate::common::config::Config::read(&config).unwrap();
            assert!(cfg.settings.recovery.enabled && cfg.settings.recovery.restore_on_startup);
            assert_eq!(cfg.validate().is_empty(), valid);
        }
    }

    #[test]
    fn debounce_waits_for_stable_inventory_and_flush_orders_snapshots() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("recovery.ron");
        let (mut apps, mut reactor) = test_context_with_workspace_count(2);
        let now = Instant::now();
        reactor.schedule_recovery(now);
        assert!(reactor.recovery.deadline.is_none());
        reactor.config.settings.recovery.enabled = true;
        reactor.recovery.writer = Some(writer(path.clone()).unwrap());
        reactor.schedule_recovery(now);
        reactor.autosave_if_due(now + Duration::from_secs(4));
        assert!(!path.exists());
        let screen = CGRect::new(CGPoint::ZERO, CGSize::new(1000., 800.));
        apps.make_app_and_settle_on_screen(&mut reactor, screen, SpaceId::new(1), 1, make_windows(2));
        reactor.space_state.membership_complete = true;
        let now = now + Duration::from_secs(5);
        reactor.schedule_recovery(now);
        reactor.schedule_recovery(now + Duration::from_millis(300));
        reactor.autosave_if_due(now + Duration::from_millis(500));
        assert!(!path.exists());
        reactor.autosave_if_due(now + Duration::from_millis(801));
        assert!(reactor.recovery.deadline.is_none());
        reactor.prepare_shutdown(false).unwrap();
        LayoutEngine::validate_file(path.clone()).unwrap();
        let good = std::fs::read_to_string(&path).unwrap();
        reactor.space_state.membership_complete = false;
        assert!(reactor.prepare_shutdown(true).is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), good);
        reactor.space_state.membership_complete = true;
        assert!(reactor.recovery.submit("incomplete".into(), true).is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), good);
        let second = format!("{good}\n");
        reactor.recovery.submit(second.clone(), true).unwrap();
        let previous = path.with_extension("previous.ron");
        assert_eq!(std::fs::read_to_string(&previous).unwrap(), good);
        std::fs::write(&path, "corrupt").unwrap();
        reactor.recovery.submit(second.clone(), true).unwrap();
        assert_eq!(std::fs::read_to_string(previous).unwrap(), good);
        assert_eq!(std::fs::read_to_string(path).unwrap(), second);
    }
}
