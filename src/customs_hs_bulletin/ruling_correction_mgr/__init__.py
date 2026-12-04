"""M8 争议裁定补正受理与分段税率激活模块。"""

from customs_hs_bulletin.ruling_correction_mgr.contracts import (
    CorrectionVerdict,
    EvidenceSegment,
    HeldSegment,
    RateActivationSegment,
)
from customs_hs_bulletin.ruling_correction_mgr.service import CorrectionAcceptanceManager

__all__ = [
    "CorrectionVerdict",
    "EvidenceSegment",
    "HeldSegment",
    "RateActivationSegment",
    "CorrectionAcceptanceManager",
]
