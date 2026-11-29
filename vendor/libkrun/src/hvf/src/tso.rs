//! Per-task memory model. x86 code translated by Rosetta assumes total store
//! ordering; Apple cores provide it through ACTLR_EL1.EnTSO, which
//! Hypervisor.framework exposes per vCPU. A guest kernel that tracks the model
//! per task makes this vendor call on the vCPU it switches, so only Rosetta's
//! threads pay for TSO.

use std::env;
use std::sync::LazyLock;

use crate::bindings::{
    HV_SUCCESS, hv_return_t, hv_sys_reg_t_HV_SYS_REG_ACTLR_EL1, hv_vcpu_get_sys_reg,
    hv_vcpu_set_sys_reg,
};
use crate::vendor_call::NOT_SUPPORTED;

/// `x1` = 1 selects TSO, 0 the default arm64 model. Returns 0, or
/// [`NOT_SUPPORTED`] when the host cannot switch.
pub const SET_MEM_MODEL: u64 = 0xC600_4B10;

const ACTLR_EL1_EN_TSO: u64 = 1 << 1;

static ENABLED: LazyLock<bool> = LazyLock::new(|| env::var("KATAMARAN_TSO").as_deref() != Ok("0"));

fn set_mem_model_with<G, S>(enabled: bool, model: u64, get_actlr: G, set_actlr: S) -> u64
where
    G: FnOnce() -> Result<u64, hv_return_t>,
    S: FnOnce(u64) -> hv_return_t,
{
    if !enabled || model > 1 {
        return NOT_SUPPORTED;
    }
    let Ok(actlr) = get_actlr() else {
        return NOT_SUPPORTED;
    };
    let next = if model == 1 {
        actlr | ACTLR_EL1_EN_TSO
    } else {
        actlr & !ACTLR_EL1_EN_TSO
    };
    if set_actlr(next) == HV_SUCCESS {
        0
    } else {
        NOT_SUPPORTED
    }
}

/// Must run on the thread that owns `vcpuid`.
pub fn set_mem_model(vcpuid: u64, model: u64) -> u64 {
    set_mem_model_with(
        *ENABLED,
        model,
        || {
            let mut actlr: u64 = 0;
            // SAFETY: plain register read on the calling thread's own vCPU.
            let ret = unsafe {
                hv_vcpu_get_sys_reg(vcpuid, hv_sys_reg_t_HV_SYS_REG_ACTLR_EL1, &mut actlr)
            };
            if ret == HV_SUCCESS {
                Ok(actlr)
            } else {
                Err(ret)
            }
        },
        |next| {
            // SAFETY: plain register write on the calling thread's own vCPU.
            unsafe { hv_vcpu_set_sys_reg(vcpuid, hv_sys_reg_t_HV_SYS_REG_ACTLR_EL1, next) }
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[test]
    fn preserves_unrelated_actlr_bits_when_toggling_tso() {
        let initial = 0xDEAD_BEEF_0000_0005_u64;
        let written = Cell::new(None);

        let ret = set_mem_model_with(
            true,
            1,
            || Ok(initial),
            |val| {
                written.set(Some(val));
                HV_SUCCESS
            },
        );
        assert_eq!(ret, 0);
        assert_eq!(written.get(), Some(initial | ACTLR_EL1_EN_TSO));

        let ret = set_mem_model_with(
            true,
            0,
            || Ok(initial | ACTLR_EL1_EN_TSO),
            |val| {
                written.set(Some(val));
                HV_SUCCESS
            },
        );
        assert_eq!(ret, 0);
        assert_eq!(written.get(), Some(initial));
    }

    #[test]
    fn disabled_env_returns_not_supported_without_register_access() {
        let called = Cell::new(false);
        for model in [0, 1] {
            let ret = set_mem_model_with(
                false,
                model,
                || {
                    called.set(true);
                    Ok(0)
                },
                |_| {
                    called.set(true);
                    HV_SUCCESS
                },
            );
            assert_eq!(ret, NOT_SUPPORTED);
        }
        assert!(!called.get());
    }

    #[test]
    fn invalid_model_returns_not_supported_without_register_access() {
        let called = Cell::new(false);
        for model in [2, u64::MAX] {
            let ret = set_mem_model_with(
                true,
                model,
                || {
                    called.set(true);
                    Ok(0)
                },
                |_| {
                    called.set(true);
                    HV_SUCCESS
                },
            );
            assert_eq!(ret, NOT_SUPPORTED);
        }
        assert!(!called.get());
    }

    #[test]
    fn get_sys_reg_failure_returns_not_supported_without_write() {
        let write_called = Cell::new(false);
        let ret = set_mem_model_with(
            true,
            1,
            || Err(-1),
            |_| {
                write_called.set(true);
                HV_SUCCESS
            },
        );
        assert_eq!(ret, NOT_SUPPORTED);
        assert!(!write_called.get());
    }

    #[test]
    fn set_sys_reg_failure_returns_not_supported() {
        let written = Cell::new(None);
        let ret = set_mem_model_with(
            true,
            1,
            || Ok(1 << 4),
            |val| {
                written.set(Some(val));
                -1
            },
        );
        assert_eq!(ret, NOT_SUPPORTED);
        assert_eq!(written.get(), Some((1 << 4) | ACTLR_EL1_EN_TSO));
    }
}
