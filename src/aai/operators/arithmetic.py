"""Device-local P-core temporal arithmetic. Weights, neural outputs and state remain FP32."""

import torch
from torch import nn

POLICY = "pcore-temporal-rne32-v1"


class _RoundSum(torch.autograd.Function):
    """Narrow the exact sum of two bounded doubles once; use the affine derivative."""

    @staticmethod
    def forward(ctx, product, bias):
        # A product of two binary32 values fits exactly in binary64 (at most
        # 48 significant bits). FastTwoSum recovers the exact residual including
        # under cancellation; all nonzero terms fit the normal binary64 range.
        ctx.product_shape = product.shape
        ctx.bias_shape = bias.shape
        summed = product + bias
        large_product = product.abs() >= bias.abs()
        large = torch.where(large_product, product, bias)
        small = torch.where(large_product, bias, product)
        residual = small - (summed - large)
        # Jam inexact sums to odd before narrowing. All binary32 midpoints,
        # including the overflow and subnormal boundaries, have even binary64
        # low bits. An adjacent odd binary64 number cannot cross a midpoint.
        # This handles the rare double-round cases of plain double().float().
        even = (summed.contiguous().view(torch.int64) & 1) == 0
        direction = torch.copysign(torch.full_like(residual, float("inf")), residual)
        jammed = torch.where(
            even & (residual != 0), torch.nextafter(summed, direction), summed
        )
        return jammed.to(torch.float32)

    @staticmethod
    def backward(ctx, grad):
        # As with native floating affine operators, differentiate the real
        # affine function. The rounding-code branches are not forward weights.
        grad = grad.to(torch.float64)
        return grad.sum_to_size(ctx.product_shape), grad.sum_to_size(ctx.bias_shape)


def single_round_affine(x, weight, bias):
    if any(t.dtype != torch.float32 for t in (x, weight, bias)):
        raise ValueError("Temporal affine operands must be FP32")
    if (
        x.ndim == 0
        or x.shape[-1] != 1
        or weight.ndim != 2
        or weight.shape[1] != 1
        or bias.shape != weight.shape[:1]
    ):
        raise ValueError(
            "Expected scalar input and one bias per learned temporal channel"
        )
    product = x.to(torch.float64) * weight[:, 0].to(torch.float64)
    return _RoundSum.apply(product, bias.to(torch.float64))


class SingleRoundLinear(nn.Linear):
    """Keep the original Parameter objects, state keys, hooks and reset contract."""

    def __init__(self, native):
        nn.Module.__init__(self)
        self.in_features = native.in_features
        self.out_features = native.out_features
        self.weight = native.weight
        self.bias = native.bias

    def forward(self, x):
        return single_round_affine(x, self.weight, self.bias)


def scale_ticks(x, divisor):
    """RN32(x / divisor) on finite consumed FP32 values, for positive int64 divisors."""
    if x.dtype != torch.float32 or type(divisor) is not int or not 0 < divisor < 2**63:
        raise ValueError("Temporal scaling requires FP32 and a positive int64 divisor")
    if divisor == 1:
        return x
    if divisor != 1_000_000:
        raise ValueError("Unexpected course tick scale")
    # In units of half an output FP32 ulp, x is integral (divisor >= 1).
    # A non-midpoint quotient is at least 1/divisor such units from a tie.
    # A binary64 division rounding error is <= 2^-29 such units. Exact
    # midpoints are binary64-exact, also for subnormal FP32 results. A tensor
    # denominator on the operand device avoids a host scalar reciprocal path.
    wide = x.to(torch.float64)
    return torch.div(wide, torch.full_like(wide, divisor)).to(torch.float32)


def scaled_temporal_input(scale):
    def pre_hook(module, args):
        return (scale_ticks(args[0], scale),)

    return pre_hook
