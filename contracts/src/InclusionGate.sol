// SPDX-License-Identifier: MIT
pragma solidity ^0.8.28;

/// @title InclusionGate
/// @notice Forwards to `target` in the composer's simulation, where the block's
/// randomness reads as zero, but reverts in a mined L1 block.
contract InclusionGate {
    event Forwarded(uint256 blockNumber);

    error Included(uint256 blockNumber);

    address public immutable target;

    constructor(address target_) {
        target = target_;
    }

    fallback() external payable {
        if (block.prevrandao != 0) revert Included(block.number);
        emit Forwarded(block.number);
        (bool ok, bytes memory ret) = target.call{value: msg.value}(msg.data);
        if (!ok) {
            assembly {
                revert(add(ret, 0x20), mload(ret))
            }
        }
        assembly {
            return(add(ret, 0x20), mload(ret))
        }
    }
}
