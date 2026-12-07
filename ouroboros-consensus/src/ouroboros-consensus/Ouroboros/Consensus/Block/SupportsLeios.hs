{-# LANGUAGE OverloadedStrings #-}

-- | See 'BlockSupportsLeios'.
module Ouroboros.Consensus.Block.SupportsLeios
  ( ApplyEndorserBlockError (..)
  , BlockSupportsLeios (..)
  , defaultApplyEndorserBlock
  , defaultBlockLeiosCert
  , defaultLedgerAnnouncedLeiosPoint
  ) where

import Cardano.Crypto.Leios (LeiosCert)
import Cardano.Ledger.Binary (DecoderError (..))
import Ouroboros.Consensus.Ledger.Basics
  ( ComputeLedgerEvents
  , LedgerConfig
  , LedgerResult
  , LedgerState
  )
import Ouroboros.Consensus.Ledger.Tables (ReadLedgerTables)
import Ouroboros.Consensus.Ledger.Tables.MapKind (DiffMK, EmptyMK)
import Ouroboros.Consensus.Leios.Types (LeiosPoint, SerialisedEndorserBlock)

-- | What a block and its ledger say about Leios.
class BlockSupportsLeios blk where
  -- | The Leios certificate the block contains, if any, which certifies the
  -- endorser block its predecessor announced.
  blockLeiosCert :: blk -> Maybe LeiosCert

  -- | The endorser block announced by the last block applied to reach this
  -- state, if any, as the ledger records it to check a certificate against.
  ledgerAnnouncedLeiosPoint :: LedgerState blk mk -> Maybe LeiosPoint

  -- | Apply the endorser block announced by the last block applied to reach
  -- this state, without validating its transactions: the certificate of the
  -- next block vouches for them.
  --
  -- The endorser block decodes in the era of the state, which is at the slot
  -- of the block that announced it.
  --
  -- With 'ComputeLedgerEvents', the result carries the ledger events of the
  -- endorser block's transactions, such as deposits.
  applyEndorserBlock ::
    Monad m =>
    ComputeLedgerEvents ->
    LedgerConfig blk ->
    ReadLedgerTables m blk ->
    SerialisedEndorserBlock ->
    LedgerState blk EmptyMK ->
    m (Either ApplyEndorserBlockError (LedgerResult blk (LedgerState blk DiffMK)))

  -- | Put the transactions of an endorser block into the body of the block
  -- that certifies it. This is the form node-to-client ChainSync sends.
  --
  -- Only for a block that certifies an endorser block: any transactions
  -- already in the body are replaced.
  --
  -- The header stays the same, so its body hash and body size don't match the
  -- body.
  -- The transactions are decoded in the era of the block: an endorser block
  -- is always certified in the same era it was announced in.
  --
  -- By default this returns 'Left', which suits block types that have no
  -- endorser blocks.
  inlineEndorserBlockTxs :: SerialisedEndorserBlock -> blk -> Either DecoderError blk
  inlineEndorserBlockTxs _serialised _blk =
    Left $ DecoderErrorCustom "EndorserBlock" "this block type has no endorser blocks"

  -- | For clients that run their own ledger: apply a block as node-to-client
  -- ChainSync sends it, in two steps, as the node does.
  --
  -- This is the first step: apply the endorser block's transactions from the
  -- block's body, and return the block without them. Then tick and apply that
  -- block, as usual.
  --
  -- With the hard fork combinator, a block that certifies nothing
  -- ('blockLeiosCert') comes back as it is, so a client can call this for
  -- every block.
  --
  -- The transactions are not checked against the announcement: the node
  -- already did, and node-to-client is a trusted local connection.
  --
  -- By default this returns 'Left', which suits block types that have no
  -- endorser blocks.
  applyInlinedEndorserBlockTxs ::
    Monad m =>
    ComputeLedgerEvents ->
    LedgerConfig blk ->
    ReadLedgerTables m blk ->
    blk ->
    LedgerState blk EmptyMK ->
    m (Either ApplyEndorserBlockError (LedgerResult blk (LedgerState blk DiffMK), blk))
  applyInlinedEndorserBlockTxs _evs _cfg _readTables _blk _st =
    pure $ Left NotSupportedApplyEndorserBlock

-- | Why an endorser block cannot be applied.
data ApplyEndorserBlockError
  = -- | The endorser block does not decode.
    UndecodableEndorserBlock DecoderError
  | -- | The block type, or the era of the ledger state, has no endorser blocks.
    NotSupportedApplyEndorserBlock
  | -- | The block is from another era than the ledger state.
    BlockFromOtherEraApplyEndorserBlock
  deriving (Eq, Show)

-- | 'blockLeiosCert' for a block type that never contains a Leios certificate.
defaultBlockLeiosCert :: blk -> Maybe LeiosCert
defaultBlockLeiosCert _blk = Nothing

-- | 'ledgerAnnouncedLeiosPoint' for a block type without endorser blocks.
defaultLedgerAnnouncedLeiosPoint :: LedgerState blk mk -> Maybe LeiosPoint
defaultLedgerAnnouncedLeiosPoint _st = Nothing

-- | 'applyEndorserBlock' for a block type without endorser blocks.
defaultApplyEndorserBlock ::
  Monad m =>
  ComputeLedgerEvents ->
  LedgerConfig blk ->
  ReadLedgerTables m blk ->
  SerialisedEndorserBlock ->
  LedgerState blk EmptyMK ->
  m (Either ApplyEndorserBlockError (LedgerResult blk (LedgerState blk DiffMK)))
defaultApplyEndorserBlock _evs _cfg _readTables _serialised _st =
  pure $ Left NotSupportedApplyEndorserBlock
