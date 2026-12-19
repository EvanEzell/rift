use super::snapshot::PersistedLayout;
use super::*;

/// Crash-safe replacement of `path`. Returning success means the complete file reached the
/// filesystem, because SaveAndExit terminates the process immediately afterwards.
fn write_atomically(path: &Path, contents: &str) -> std::io::Result<()> {
    let parent = path.parent().filter(|parent| !parent.as_os_str().is_empty());
    if let Some(parent) = parent {
        fs::create_dir_all(parent)?;
    }
    let (temporary, mut file) = loop {
        let sequence = SAVE_TEMP_COUNTER.fetch_add(1, AtomicOrdering::Relaxed);
        let suffix = format!("{}.{sequence}.tmp", std::process::id());
        let temporary = path.with_extension(match path.extension() {
            Some(extension) => format!("{}.{suffix}", extension.to_string_lossy()),
            None => suffix,
        });
        match OpenOptions::new().write(true).create_new(true).mode(0o600).open(&temporary) {
            Ok(file) => break (temporary, file),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    };
    let result = (|| {
        file.write_all(contents.as_bytes())?;
        file.sync_all()?;
        drop(file);
        // The rename is the commit point; syncing the directory makes it durable.
        fs::rename(&temporary, path)?;
        if let Some(parent) = parent {
            File::open(parent)?.sync_all()?;
        }
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(temporary);
    }
    result
}

impl LayoutEngine {
    /// Check that a layout file can be loaded, without building an engine from it.
    pub fn validate_file(path: PathBuf) -> anyhow::Result<()> {
        PersistedLayout::read(&path).map(|_| ())
    }

    /// Load the master snapshot used for process startup and report its persisted coverage.
    pub fn load_for_startup_restore(path: PathBuf) -> anyhow::Result<Self> {
        Self::load_snapshot(path, false)
    }

    /// Try the newest usable automatic snapshot without changing the master.
    pub fn recover_for_startup(
        path: PathBuf,
        settings: &VirtualWorkspaceSettings,
        layout: &LayoutSettings,
    ) -> Option<Self> {
        let backup = path.with_extension("previous.ron");
        for candidate in [path, backup] {
            let result = Self::load_snapshot(candidate.clone(), true).and_then(|mut engine| {
                engine.finish_loading(settings, layout).map_err(anyhow::Error::msg)?;
                Ok(engine)
            });
            match result {
                Ok(engine) => return Some(engine),
                Err(error) if error.downcast_ref::<std::io::Error>()
                    .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) => {}
                Err(error) => tracing::warn!(path = %candidate.display(), %error,
                    "Skipping unusable recovery snapshot"),
            }
        }
        None
    }

    fn load_snapshot(path: PathBuf, automatic: bool) -> anyhow::Result<Self> {
        let snapshot = PersistedLayout::read(&path)?;
        let schema_version = snapshot.schema_version;
        let active = snapshot.saved_active_space();
        let mut engine = snapshot.into_engine();
        if automatic {
            engine.remember_startup_focus(active);
        }
        engine.await_topology();
        let unavailable_windows = engine.discard_unmatchable_startup_candidates(
            |window, id| {
                crate::sys::window_server::get_window(
                    crate::sys::window_server::WindowServerId::new(id),
                )
                .is_some_and(|info| info.pid == window.pid)
            },
            crate::sys::app::is_bundle_running,
        );
        tracing::info!(
            path = %path.display(),
            schema_version,
            native_spaces = engine.persistence.unresolved_spaces.len(),
            virtual_workspaces = engine.workspaces.workspaces.len(),
            restore_candidates = engine.persistence.pending.len(),
            unavailable_windows_ignored = unavailable_windows,
            "Loaded persisted layout for startup restore"
        );
        Ok(engine)
    }

    pub(super) fn remember_startup_focus(&mut self, active: Option<SpaceId>) {
        self.persistence.startup_focus = active.and_then(|space| {
            let workspace = self.workspaces.active_workspace(space)?;
            Some((workspace, self.workspaces.last_focused_window(space, workspace)))
        });
    }

    /// Hold every saved destination until `resolve_saved_spaces` has proven it.
    pub(super) fn await_topology(&mut self) {
        self.persistence.awaiting_topology = true;
        self.persistence.unresolved_spaces =
            self.workspaces.workspaces.values().map(|workspace| workspace.space).collect();
    }

    pub(crate) fn deserialize_from_str(buf: &str) -> anyhow::Result<Self> {
        Ok(PersistedLayout::parse(buf)?.into_engine())
    }

    /// Capture and atomically save one coherent snapshot, leaving the engine untouched. A file
    /// that would not load is never committed.
    pub fn save_current_layout(
        &self,
        path: PathBuf,
        window_store: &WindowStore,
        active_space: Option<SpaceId>,
    ) -> std::io::Result<()> {
        let serialized = self.capture_layout(window_store, active_space)?;
        Self::write_layout(&path, &serialized, false)
    }

    /// Capture only on the reactor thread; validation and disk I/O can run elsewhere.
    pub(crate) fn capture_layout(
        &self,
        window_store: &WindowStore,
        active_space: Option<SpaceId>,
    ) -> std::io::Result<String> {
        if self.persistence.awaiting_topology && !self.persistence.pending.is_empty() {
            return Err(std::io::Error::other("saved layout is still waiting for displays"));
        }
        Ok(self.snapshot_string(window_store, active_space))
    }

    pub(crate) fn write_layout(
        path: &Path,
        serialized: &str,
        keep_previous: bool,
    ) -> std::io::Result<()> {
        PersistedLayout::parse(serialized).map_err(|error| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string())
        })?;
        if keep_previous {
            match fs::read_to_string(path) {
                Ok(previous) if previous == serialized => return Ok(()),
                Ok(previous) if PersistedLayout::parse(&previous).is_ok() => {
                    write_atomically(&path.with_extension("previous.ron"), &previous)?;
                }
                Err(error) if !matches!(error.kind(), std::io::ErrorKind::NotFound | std::io::ErrorKind::InvalidData) => {
                    return Err(error);
                }
                _ => {}
            }
        }
        write_atomically(path, serialized)
    }

    pub fn serialize_to_string(&self, window_store: &WindowStore) -> String {
        self.snapshot_string(window_store, None)
    }

    pub fn finish_loading(
        &mut self,
        virtual_workspace_config: &VirtualWorkspaceSettings,
        layout_settings: &LayoutSettings,
    ) -> Result<(), String> {
        let plan = self.workspaces.plan_settings_names(virtual_workspace_config, true)?;
        self.apply_layout_settings(layout_settings);
        self.app_rules = AppRuleEngine::new(&virtual_workspace_config.app_rules);
        self.workspaces.apply_settings(virtual_workspace_config, layout_settings, plan);
        Ok(())
    }
}

impl PersistedLayout {
    pub(super) fn read(path: &Path) -> anyhow::Result<Self> {
        let mut buf = String::new();
        File::open(path)?.read_to_string(&mut buf)?;
        Self::parse(&buf)
    }
}
