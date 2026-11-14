//! Device identity stored in snapshots.

use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

/// Identity of the device that created a snapshot.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeviceInfo {
    /// Stable opaque device identifier.
    pub id: String,
    /// Human-readable device name.
    pub name: String,
    /// Operating system label.
    pub os: String,
}

impl DeviceInfo {
    /// Creates and validates a device identity.
    pub fn new(
        id: impl Into<String>,
        name: impl Into<String>,
        os: impl Into<String>,
    ) -> Result<Self> {
        let device = Self {
            id: id.into(),
            name: name.into(),
            os: os.into(),
        };
        device.validate()?;
        Ok(device)
    }

    /// Validates field lengths and characters.
    pub fn validate(&self) -> Result<()> {
        if self.id.is_empty() || self.id.len() > 128 {
            return Err(Error::InvalidPath(
                "device ID must be between 1 and 128 characters".to_owned(),
            ));
        }
        if self.name.len() > 256 || self.os.len() > 128 {
            return Err(Error::InvalidPath(
                "device name or OS label is too long".to_owned(),
            ));
        }
        for (label, value) in [("id", &self.id), ("name", &self.name), ("os", &self.os)] {
            if value.chars().any(char::is_control) {
                return Err(Error::InvalidPath(format!(
                    "device {label} contains a control character"
                )));
            }
        }
        Ok(())
    }
}
