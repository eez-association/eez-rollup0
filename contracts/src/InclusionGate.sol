// SPDX-License-Identifier: MIT
pragma solidity ^0.8.28;

import {EEZ} from "eez-core-protocol/src/EEZ.sol";

/// @title InclusionGate
/// @notice Forwards to `target` in the composer's simulation, which runs without
/// the postBatch, but reverts in a block where the rollup's batch landed.
contract InclusionGate {
    event Forwarded(uint256 blockNumber);

    error Included(uint256 blockNumber);

    address public immutable target;
    EEZ public immutable eez;
    uint64 public immutable rollupId;

    constructor(address target_, EEZ eez_, uint64 rollupId_) {
        target = target_;
        eez = eez_;
        rollupId = rollupId_;
    }

    fallback() external payable {
        if (eez.lastVerifiedBlock(rollupId) == block.number) revert Included(block.number);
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
