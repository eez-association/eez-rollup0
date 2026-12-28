//! Solidity ABI types for the pinned `eez-core-protocol` contracts.
//!
//! The L1 types mirror `IEEZ.sol`; the separate L2 family mirrors
//! `IEEZL2.sol`. Field order and integer widths are part of the wire ABI.

use alloy_sol_types::sol;

/// Converts an unsigned EVM value to the protocol's signed `int192` balance
/// delta without truncation or accepting values above `int192::MAX`.
pub fn u256_to_i192(value: alloy_primitives::U256) -> Option<alloy_primitives::aliases::I192> {
    let [low, middle, high, overflow] = value.into_limbs();
    if overflow != 0 {
        return None;
    }
    let magnitude = alloy_primitives::aliases::U192::from_limbs([low, middle, high]);
    alloy_primitives::aliases::I192::checked_from_sign_and_abs(
        alloy_primitives::Sign::Positive,
        magnitude,
    )
}

sol! {
    /// One rollup state transition carried by an L1 entry.
    #[derive(Debug)]
    struct RollupUpdateSol {
        uint64 rollupId;
        int192 etherDelta;
        bytes32 currentRoot;
        bytes32 newRoot;
    }

    /// A composer assertion about a rollup's live state root.
    #[derive(Debug)]
    struct ExpectedRootPerRollupSol {
        uint64 rollupId;
        bytes32 root;
    }

    /// One cross-chain call executed on L1.
    #[derive(Debug)]
    struct L2ToL1CallSol {
        uint16 revertNextNCalls;
        bool isStatic;
        uint64 gas;
        address sourceAddress;
        uint64 sourceRollupId;
        address targetAddress;
        uint256 value;
        bytes data;
    }

    /// The expected result of a reentrant L1-to-L2 call.
    #[derive(Debug)]
    struct ExpectedL1ToL2CallSol {
        bytes32 expectedL1toL2Hash;
        L2ToL1CallSol[] l2ToL1Calls;
        bytes32 revertedOrStaticRollingHash;
        bool success;
        bytes returnData;
    }

    /// One mutable top-level L1 execution entry.
    #[derive(Debug, Default)]
    struct ExecutionEntrySol {
        RollupUpdateSol[] rollupUpdates;
        bytes32 proxyEntryHash;
        L2ToL1CallSol[] l2ToL1Calls;
        ExpectedL1ToL2CallSol[] expectedL1ToL2Calls;
        bytes32 rollingHash;
        uint64 destinationRollupId;
        bool success;
        bytes returnData;
    }

    /// One read-only top-level L1 execution entry.
    #[derive(Debug, Default)]
    struct StaticExecutionEntrySol {
        ExpectedRootPerRollupSol[] expectedRoots;
        bytes32 proxyEntryHash;
        L2ToL1CallSol[] l2ToL1Calls;
        bytes32 rollingHash;
        uint64 destinationRollupId;
        bool success;
        bytes returnData;
    }

    /// A participating rollup and its selected proof-system indices.
    #[derive(Debug)]
    struct RollupIdWithProofSystemsSol {
        uint64 rollupId;
        uint64[] proofSystemIndexes;
    }

    /// The single argument to `EEZ.postAndVerifyBatch`.
    #[derive(Debug, Default)]
    struct ProofSystemBatchPerVerificationEntriesSol {
        ExpectedRootPerRollupSol[] expectedRootPerRollup;
        ExecutionEntrySol[] entries;
        StaticExecutionEntrySol[] staticEntries;
        uint256 immediateEntryCount;
        uint256 immediateStaticEntryCount;
        address[] proofSystems;
        RollupIdWithProofSystemsSol[] rollupIdsWithProofSystems;
        uint256[] blobIndices;
        bytes callData;
        bytes[] proofs;
        uint64 blockNumber;
        bool bindMsgSenderInPublicInput;
    }

    function postAndVerifyBatch(
        ProofSystemBatchPerVerificationEntriesSol batch
    ) external;

    function executeL2Txs(uint64 rollupId) external returns (bytes);

    function rollups(uint64 rollupId)
        external
        view
        returns (address rollupContract, bytes32 root, uint256 etherBalance);

    function staticCrossChainCall(address sourceAddress, bytes callData) external view returns (bytes);

    /// L1 holds no entry for the call.
    #[derive(Debug)]
    error ExecutionNotFound();

    event BatchPosted(bytes32 sharedPublicInput, uint64[] rollupIds);

    event L2ExecutionPerformed(uint64 indexed rollupId, bytes32 newRoot, uint256 etherBalance);

    event ExecutionConsumed(
        bytes32 indexed crossChainCallHash, uint64 indexed rollupId, uint256 indexed entryQueueIndex
    );

    event L2TxSkipped(uint256 indexed entryIndex, bytes revertData);

    event EntryExecuted(uint256 indexed entryIndex, bytes32 rollingHash);

    event CrossChainCallExecuted(
        bytes32 indexed crossChainCallHash,
        address indexed proxy,
        address sourceAddress,
        bytes callData,
        uint256 value
    );
}

/// Alias for the batch accepted by the protocol's `postAndVerifyBatch` ABI.
///
/// Composition builds partial batches containing source-side or target-side
/// entries. Downstream settlement may merge them and attach state updates,
/// proof-system metadata, and proofs.
pub type EvmBatch = ProofSystemBatchPerVerificationEntriesSol;

/// Topic0 of the EEZ events in the L1 batch-scan log grammar (`docs/l1-batch-scan.md`).
pub const SCANNED_TOPICS: [alloy_primitives::B256; 5] = [
    <BatchPosted as alloy_sol_types::SolEvent>::SIGNATURE_HASH,
    <ExecutionConsumed as alloy_sol_types::SolEvent>::SIGNATURE_HASH,
    <L2ExecutionPerformed as alloy_sol_types::SolEvent>::SIGNATURE_HASH,
    <EntryExecuted as alloy_sol_types::SolEvent>::SIGNATURE_HASH,
    <L2TxSkipped as alloy_sol_types::SolEvent>::SIGNATURE_HASH,
];

/// Events whose ABI differs specifically on `EEZL2`.
pub mod eez_l2_events {
    use alloy_sol_types::sol;

    sol! {
        /// Emitted when a mutable call leaves an L2 through a proxy.
        ///
        /// `callGas` is the manager-entry gas value included in the call hash.
        /// It is zero when the deployed manager has `USE_GAS_LEFT` disabled.
        event CrossChainCallExecuted(
            bytes32 indexed crossChainCallHash,
            address indexed proxy,
            address sourceAddress,
            bytes callData,
            uint256 value,
            uint64 callGas
        );
    }
}

// The L2 ABI is a separate, leaner family: one rollup means entries do not
// carry L1 state updates or destination routing.
sol! {
    /// One cross-chain call executed on this L2.
    #[derive(Debug)]
    struct CrossChainCallSol {
        uint16 revertNextNCalls;
        bool isStatic;
        uint64 gas;
        address sourceAddress;
        uint64 sourceRollupId;
        address targetAddress;
        uint256 value;
        bytes data;
    }

    /// The expected result of a reentrant call leaving this L2.
    #[derive(Debug)]
    struct ExpectedOutgoingCrossChainCallSol {
        bytes32 expectedOutgoingHash;
        CrossChainCallSol[] incomingCalls;
        bytes32 revertedOrStaticRollingHash;
        bool success;
        bytes returnData;
    }

    /// One mutable top-level L2 execution entry.
    #[derive(Debug, Default)]
    struct L2ExecutionEntrySol {
        bytes32 proxyEntryHash;
        CrossChainCallSol[] incomingCalls;
        ExpectedOutgoingCrossChainCallSol[] expectedOutgoingCalls;
        bytes32 rollingHash;
        bool success;
        bytes returnData;
    }

    /// One read-only top-level L2 execution entry.
    #[derive(Debug, Default)]
    struct L2StaticExecutionEntrySol {
        uint256 expectedEntryIndex;
        bytes32 proxyEntryHash;
        CrossChainCallSol[] incomingCalls;
        bytes32 rollingHash;
        bool success;
        bytes returnData;
    }

    function loadExecutionTable(
        L2ExecutionEntrySol[] _entries,
        L2StaticExecutionEntrySol[] _staticEntries
    ) external payable;

    function executeIncomingCrossChainCall(
        L2ExecutionEntrySol[] _entries,
        L2StaticExecutionEntrySol[] _staticEntries
    ) external payable returns (bytes);
}

// `EEZBase` surface shared by `EEZ` (L1) and `EEZL2` (L2), plus the
// `CrossChainProxy` entry point the managers drive. Slot composition replays
// these frames verbatim instead of shortcutting the manager path, so the
// signatures live next to the batch ABI rather than at each call site.
sol! {
    /// Public getter over `mapping(address => ProxyInfo) authorizedProxies`.
    /// Solidity flattens the struct into its three members.
    function authorizedProxies(address proxy)
        external
        view
        returns (bool isProxy, address originalAddress, uint64 originalRollupId);

    /// Permissionless CREATE2 deployment + registration of a remote address's proxy.
    function createCrossChainProxy(address originalAddress, uint64 originalRollupId)
        external
        returns (address proxy);

    /// Deterministic CREATE2 address of `originalAddress`'s proxy on this chain.
    function computeCrossChainProxyAddress(address originalAddress, uint64 originalRollupId)
        external
        view
        returns (address);

    /// `CrossChainProxy.executeOnBehalf` — forwards `value` + `data` to
    /// `destination` when the caller is the manager.
    function executeOnBehalf(address destination, uint64 callGas, bytes data) external payable;
}

// The attestation settings a composer reads before collecting proofs: the
// rollup manager's (`Rollup.sol`) and each `ECDSAProofSystem`'s.
sol! {
    /// Distinct proof systems a batch must carry for the rollup.
    function threshold() external view returns (uint256);

    /// The vkey the manager registers for `proofSystem`, zero if none.
    function verificationKey(address proofSystem) external view returns (bytes32);

    /// The key an `ECDSAProofSystem` accepts.
    function signer() external view returns (address);
}

#[cfg(test)]
mod selector_locks {
    //! ABI pins from `eez-core-protocol` commit 143d87e.
    use super::*;
    use alloy_sol_types::SolCall;

    #[test]
    fn manager_and_proxy_selectors_match_upstream() {
        assert_eq!(
            executeOnBehalfCall::SELECTOR,
            [0x82, 0x05, 0xf3, 0xe1],
            "CrossChainProxy.executeOnBehalf selector drifted from pinned protocol"
        );
        assert_eq!(
            createCrossChainProxyCall::SELECTOR,
            [0xa7, 0x58, 0x7c, 0x62],
            "createCrossChainProxy selector drifted from pinned protocol"
        );
        assert_eq!(
            computeCrossChainProxyAddressCall::SELECTOR,
            [0xeb, 0x20, 0xc0, 0xaa],
            "computeCrossChainProxyAddress selector drifted from pinned protocol"
        );
        assert_eq!(
            authorizedProxiesCall::SELECTOR,
            [0x36, 0x0d, 0x95, 0xb6],
            "authorizedProxies getter selector drifted from pinned protocol"
        );
    }

    #[test]
    fn l2_selectors_match_upstream() {
        assert_eq!(
            loadExecutionTableCall::SELECTOR,
            eez_primitives::LOAD_EXECUTION_TABLE_SELECTOR,
            "loadExecutionTable selector drifted from pinned protocol"
        );
        assert_eq!(
            executeIncomingCrossChainCallCall::SELECTOR,
            eez_primitives::EXECUTE_INCOMING_SELECTOR,
            "executeIncomingCrossChainCall selector drifted from pinned protocol"
        );
    }

    #[test]
    fn l1_selectors_match_upstream() {
        assert_eq!(
            postAndVerifyBatchCall::SELECTOR,
            [0xe4, 0xa4, 0x80, 0xe4],
            "postAndVerifyBatch selector drifted from pinned protocol"
        );
        assert_eq!(
            executeL2TxsCall::SELECTOR,
            [0xdc, 0x6d, 0x11, 0xfa],
            "executeL2Txs selector drifted from pinned protocol"
        );
        assert_eq!(
            staticCrossChainCallCall::SELECTOR,
            [0x31, 0x34, 0x4a, 0xde],
            "staticCrossChainCall selector drifted from pinned protocol"
        );
    }

    /// Log scans select by these topic0s, and drift is silent: `get_logs`
    /// returns nothing and the scan reports "no entries applied".
    #[test]
    fn consumption_event_topics_match_upstream() {
        use alloy_primitives::b256;
        use alloy_sol_types::SolEvent;
        assert_eq!(
            L2ExecutionPerformed::SIGNATURE_HASH,
            alloy_primitives::b256!(
                "8945ae7d1ab7f670bc04e5b87613a2ac6904a559769517d220308f4f22cd1b66"
            ),
            "L2ExecutionPerformed topic0 drifted; settlement endpoints would read empty"
        );
        assert_eq!(
            ExecutionConsumed::SIGNATURE_HASH,
            alloy_primitives::b256!(
                "a17dc82da628b280737819918ee433b966773121ff974c081d8cbac4c6199d7d"
            ),
            "ExecutionConsumed topic0 drifted; consumed entries would read as unconsumed"
        );
        assert_eq!(
            L2TxSkipped::SIGNATURE_HASH,
            alloy_primitives::b256!(
                "31dea3928d6f7bb415eb371434f719dfc337c078c82d58146f2b8a4726002e40"
            ),
            "L2TxSkipped topic0 drifted; a skipped immediate would read as applied"
        );
        // Pins the two other scanned topics and the order of `SCANNED_TOPICS`.
        assert_eq!(
            SCANNED_TOPICS,
            [
                b256!("70159c08b708a43c8e97ba2da7378cf59ee0b44dab6d764121b8079183ea477f"),
                ExecutionConsumed::SIGNATURE_HASH,
                L2ExecutionPerformed::SIGNATURE_HASH,
                b256!("2e1562030784fdfac2cf8bb062751bb5c6d19b8e45cc3ba103a8728fb3c4281d"),
                L2TxSkipped::SIGNATURE_HASH,
            ],
            "SCANNED_TOPICS drifted (a topic or its order); posts or applied entries would misread"
        );
    }
}
