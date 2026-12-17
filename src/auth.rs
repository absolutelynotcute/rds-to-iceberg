//! Optional local bearer authentication. The file is read once at startup.
use anyhow::{Result, ensure};
use axum::{
    extract::{Request, State},
    http::{StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
};
use rustix::fs::{Mode, OFlags, open};
use std::{fs::File, io::Read, os::unix::fs::PermissionsExt, path::Path};
use subtle::ConstantTimeEq;

#[derive(Clone)]
pub struct Token([u8; 64]);

impl Token {
    pub fn load(path: &Path) -> Result<Self> {
        let file = File::from(open(
            path,
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
            Mode::empty(),
        )?);
        let meta = file.metadata()?;
        ensure!(
            meta.is_file() && meta.permissions().mode() & 0o077 == 0,
            "bearer token requires a private regular file (mode 0600 or 0400)"
        );
        let mut bytes = Vec::new();
        file.take(66).read_to_end(&mut bytes)?;
        let token = bytes.strip_suffix(b"\n").unwrap_or(&bytes);
        ensure!(
            token.len() == 64 && token.iter().all(u8::is_ascii_hexdigit),
            "expected a 64-character hexadecimal bearer token"
        );
        let mut secret = [0; 64];
        secret.copy_from_slice(token);
        Ok(Self(secret))
    }
}

pub async fn authorize(State(token): State<Token>, mut request: Request, next: Next) -> Response {
    let mut values = request.headers().get_all(header::AUTHORIZATION).iter();
    let supplied = values
        .next()
        .and_then(|v| v.as_bytes().strip_prefix(b"Bearer "));
    if values.next().is_some() || !supplied.is_some_and(|v| bool::from(token.0.as_slice().ct_eq(v)))
    {
        return (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Bearer")],
        )
            .into_response();
    }
    request.headers_mut().remove(header::AUTHORIZATION);
    next.run(request).await
}
