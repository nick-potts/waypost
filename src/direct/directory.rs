//! The signed member list and the administrator's edits to it.
use super::transport::bootstrap_relay;
use anyhow::{Context, Result, ensure};
use iroh::{EndpointId, RelayUrl, SecretKey, Signature};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs,
    io::Write,
    net::SocketAddr,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::Path,
};

// A signed directory for a few thousand machines.
pub(super) const DIRECTORY: usize = 8 << 20;

// Part of every signature, so changing it rejects every stored directory.
// It began as the ALPN and must stay these bytes if the ALPN moves on.
const SIGNED_AS: &[u8] = b"waypost/direct/1";

#[derive(Serialize, Deserialize, Clone, PartialEq)]
#[serde(rename_all = "lowercase")]
pub(super) enum Role {
    Machine,
    Reader,
}

#[derive(Serialize, Deserialize, Clone)]
pub(super) struct Member {
    pub(super) key: EndpointId,
    pub(super) addr: SocketAddr,
    pub(super) role: Role,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub(super) assignment: String,
}

#[derive(Serialize, Deserialize, Clone)]
pub(super) struct Directory {
    pub(super) admin: EndpointId,
    pub(super) revision: u64,
    pub(super) members: BTreeMap<String, Member>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) relay: Option<RelayUrl>,
}

#[derive(Serialize, Deserialize, Clone)]
pub(super) struct Invite {
    pub(super) directory: Directory,
    signature: Signature,
}

/// What a key may reach on a machine.
pub(super) enum Access {
    Operator,
    Read,
}

impl Member {
    fn parse(key: &str, addr: &str, role: &str, assignment: &str) -> Result<Self> {
        Ok(Self {
            key: key.parse()?,
            addr: addr.parse()?,
            role: serde_json::from_value(role.into())?,
            assignment: assignment.into(),
        })
    }
}

impl Directory {
    pub(super) fn machines(&self) -> impl Iterator<Item = (&String, &Member)> {
        self.members.iter().filter(|(_, m)| m.role == Role::Machine)
    }
    pub(super) fn assignments(&self) -> BTreeMap<String, String> {
        self.machines()
            .map(|(name, m)| (name.clone(), m.assignment.clone()))
            .collect()
    }
    pub(super) fn machine(&self, id: EndpointId) -> Result<(&String, &Member)> {
        self.machines()
            .find(|(_, m)| m.key == id)
            .context("not a serving member")
    }
    pub(super) fn access(&self, id: EndpointId) -> Result<Access> {
        if id == self.admin {
            return Ok(Access::Operator);
        }
        ensure!(self.members.values().any(|m| m.key == id), "not a member");
        Ok(Access::Read)
    }
    fn message(&self) -> Vec<u8> {
        serde_json::to_vec(&(SIGNED_AS, self)).unwrap()
    }
    fn admit(&mut self, name: &str, member: Member) -> Result<()> {
        ensure!(
            !name.is_empty() && !name.contains(['\n', '\r']),
            "invalid name"
        );
        ensure!(!self.members.contains_key(name), "duplicate name");
        ensure!(
            member.key != self.admin && self.members.values().all(|m| m.key != member.key),
            "duplicate key"
        );
        self.members.insert(name.into(), member);
        Ok(())
    }
}

impl Invite {
    pub(super) fn parse(bytes: &[u8]) -> Result<Self> {
        let i: Self = serde_json::from_slice(bytes)?;
        i.directory
            .admin
            .verify(&i.directory.message(), &i.signature)?;
        Ok(i)
    }
    pub(super) fn exists(dir: &Path) -> bool {
        dir.join("invite").exists()
    }
    pub(super) fn load(dir: &Path) -> Result<Self> {
        Self::parse(&fs::read(dir.join("invite"))?)
    }
    pub(super) fn save(&self, dir: &Path) -> Result<()> {
        let path = dir.join("invite.tmp");
        fs::write(&path, serde_json::to_vec(self)?)?;
        fs::rename(path, dir.join("invite"))?;
        Ok(())
    }
}

pub(super) fn secret(dir: &Path) -> Result<SecretKey> {
    Ok(SecretKey::from_bytes(
        &fs::read(dir.join("key"))?
            .try_into()
            .map_err(|_| anyhow::anyhow!("invalid key"))?,
    ))
}

/// Create a private identity in `dir` if it has none. Returns the public key.
pub fn key(dir: &Path) -> Result<EndpointId> {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)?;
    if !dir.join("key").exists() {
        let mut f = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(dir.join("key"))?;
        f.write_all(&SecretKey::generate().to_bytes())?;
    }
    Ok(secret(dir)?.public())
}

pub fn reader(dir: &Path, name: &str) -> Result<Option<EndpointId>> {
    Ok(Invite::load(dir)?
        .directory
        .members
        .get(name)
        .filter(|m| m.role == Role::Reader)
        .map(|m| m.key))
}

fn authority(dir: &Path) -> Result<(SecretKey, Directory)> {
    let sk = secret(dir)?;
    let directory = Invite::load(dir)?.directory;
    ensure!(directory.admin == sk.public(), "wrong authority");
    Ok((sk, directory))
}

fn draft(dir: &Path) -> Result<(SecretKey, Directory)> {
    if Invite::exists(dir) {
        return authority(dir);
    }
    let sk = secret(dir)?;
    let directory = Directory {
        admin: sk.public(),
        revision: 0,
        relay: bootstrap_relay()?,
        members: BTreeMap::new(),
    };
    Ok((sk, directory))
}

fn sign(dir: &Path, sk: SecretKey, mut directory: Directory) -> Result<String> {
    directory.revision += 1;
    let i = Invite {
        signature: sk.sign(&directory.message()),
        directory,
    };
    i.save(dir)?;
    Ok(serde_json::to_string(&i)?)
}

/// Sign a directory of exactly these members, as NAME KEY IP:PORT ROLE groups.
pub fn invite(dir: &Path, groups: &[String]) -> Result<String> {
    ensure!(
        groups.len().is_multiple_of(4),
        "expected NAME KEY IP:PORT ROLE groups"
    );
    let (sk, mut directory) = draft(dir)?;
    directory.members.clear();
    for g in groups.chunks_exact(4) {
        directory.admit(&g[0], Member::parse(&g[1], &g[2], &g[3], "")?)?;
    }
    sign(dir, sk, directory)
}

/// Add one member, or change the address, role or assignment of an existing key.
pub fn admit(
    dir: &Path,
    name: &str,
    key: &str,
    addr: &str,
    role: &str,
    assignment: &str,
) -> Result<String> {
    let (sk, mut directory) = draft(dir)?;
    let member = Member::parse(key, addr, role, assignment)?;
    if let Some(old) = directory.members.remove(name) {
        ensure!(old.key == member.key, "name belongs to a different key");
    }
    directory.admit(name, member)?;
    sign(dir, sk, directory)
}

pub fn remove(dir: &Path, name: &str) -> Result<String> {
    let (sk, mut directory) = draft(dir)?;
    directory.members.remove(name);
    sign(dir, sk, directory)
}

/// Update public settings together, preserving keys, roles and addresses.
pub fn assign(dir: &Path, updates: BTreeMap<String, String>) -> Result<()> {
    let (sk, mut directory) = authority(dir)?;
    let mut changed = false;
    for (name, value) in updates {
        let member = directory
            .members
            .get_mut(&name)
            .filter(|m| m.role == Role::Machine)
            .context("unknown machine")?;
        changed |= member.assignment != value;
        member.assignment = value;
    }
    if changed {
        sign(dir, sk, directory)?;
    }
    Ok(())
}
