module Event.Sorcery.Engine.Internal.FFI (
  EsBuf (..),
  EsStore,
  esAbiVersion,
  esBufFree,
  esClose,
  esCommit,
  esCommitWithJob,
  esCurrentVersion,
  esJobAcknowledge,
  esJobClaim,
  esJobClaimKind,
  esJobDeadLetter,
  esJobDefer,
  esJobEnqueue,
  esJobPoll,
  esJobRenew,
  esJobRetry,
  esLoadStream,
  esOpen,
  esSchemaReconcile,
  esSchemaRecord,
  esSnapshotDiscard,
  esSnapshotLoad,
  esSnapshotStore,
) where

import Data.Word (Word32, Word64, Word8)
import Foreign.C.Types (CInt (..), CSize)
import Foreign.Ptr (Ptr, nullPtr)
import Foreign.Storable (
  Storable (..),
  peekByteOff,
  pokeByteOff,
 )
import Prelude (IO, Int, max, (+), (<$>), (<*>))


data {-# CTYPE "event_sorcery.h" "struct EsBuf" #-} EsBuf = EsBuf
  { pointer :: Ptr Word8
  , length :: CSize
  }


data {-# CTYPE "event_sorcery.h" "struct EsStore" #-} EsStore


instance Storable EsBuf where
  sizeOf _ = pointerSize + lengthSize
  alignment _ = max pointerAlignment lengthAlignment
  peek buffer =
    EsBuf
      <$> peekByteOff buffer 0
      <*> peekByteOff buffer pointerSize
  poke buffer value = do
    pokeByteOff buffer 0 value.pointer
    pokeByteOff buffer pointerSize value.length


pointerSize :: Int
pointerSize = sizeOf (nullPtr :: Ptr Word8)


pointerAlignment :: Int
pointerAlignment = alignment (nullPtr :: Ptr Word8)


lengthSize :: Int
lengthSize = sizeOf (0 :: CSize)


lengthAlignment :: Int
lengthAlignment = alignment (0 :: CSize)


foreign import capi unsafe "event_sorcery.h es_abi_version"
  esAbiVersion :: IO Word32


foreign import capi safe "event_sorcery.h es_open"
  esOpen :: Ptr EsBuf -> Ptr (Ptr EsStore) -> Ptr EsBuf -> IO CInt


foreign import capi safe "event_sorcery.h es_load_stream"
  esLoadStream
    :: Ptr (Ptr EsStore) -> Ptr EsBuf -> Ptr EsBuf -> Ptr EsBuf -> IO CInt


foreign import capi safe "event_sorcery.h es_current_version"
  esCurrentVersion
    :: Ptr (Ptr EsStore) -> Ptr EsBuf -> Ptr Word64 -> Ptr EsBuf -> IO CInt


foreign import capi safe "event_sorcery.h es_commit"
  esCommit :: Ptr (Ptr EsStore) -> Ptr EsBuf -> Ptr EsBuf -> IO CInt


foreign import capi safe "event_sorcery.h es_commit_with_job"
  esCommitWithJob :: Ptr (Ptr EsStore) -> Ptr EsBuf -> Ptr EsBuf -> IO CInt


foreign import capi safe "event_sorcery.h es_schema_reconcile"
  esSchemaReconcile
    :: Ptr (Ptr EsStore) -> Ptr EsBuf -> Ptr Word8 -> Ptr EsBuf -> IO CInt


foreign import capi safe "event_sorcery.h es_schema_record"
  esSchemaRecord :: Ptr (Ptr EsStore) -> Ptr EsBuf -> Ptr EsBuf -> IO CInt


foreign import capi safe "event_sorcery.h es_snapshot_load"
  esSnapshotLoad
    :: Ptr (Ptr EsStore) -> Ptr EsBuf -> Ptr EsBuf -> Ptr EsBuf -> IO CInt


foreign import capi safe "event_sorcery.h es_snapshot_store"
  esSnapshotStore
    :: Ptr (Ptr EsStore) -> Ptr EsBuf -> Ptr Word64 -> Ptr EsBuf -> IO CInt


foreign import capi safe "event_sorcery.h es_snapshot_discard"
  esSnapshotDiscard :: Ptr (Ptr EsStore) -> Ptr EsBuf -> Ptr EsBuf -> IO CInt


foreign import capi safe "event_sorcery.h es_job_enqueue"
  esJobEnqueue :: Ptr (Ptr EsStore) -> Ptr EsBuf -> Ptr EsBuf -> IO CInt


foreign import capi safe "event_sorcery.h es_job_poll"
  esJobPoll
    :: Ptr (Ptr EsStore) -> Ptr EsBuf -> Ptr EsBuf -> Ptr EsBuf -> IO CInt


foreign import capi safe "event_sorcery.h es_job_claim"
  esJobClaim
    :: Ptr (Ptr EsStore) -> Ptr EsBuf -> Ptr EsBuf -> Ptr EsBuf -> IO CInt


foreign import capi safe "event_sorcery.h es_job_claim_kind"
  esJobClaimKind
    :: Ptr (Ptr EsStore) -> Ptr EsBuf -> Ptr EsBuf -> Ptr EsBuf -> IO CInt


foreign import capi safe "event_sorcery.h es_job_renew"
  esJobRenew
    :: Ptr (Ptr EsStore) -> Ptr EsBuf -> Ptr Word8 -> Ptr EsBuf -> IO CInt


foreign import capi safe "event_sorcery.h es_job_ack"
  esJobAcknowledge
    :: Ptr (Ptr EsStore) -> Ptr EsBuf -> Ptr Word8 -> Ptr EsBuf -> IO CInt


foreign import capi safe "event_sorcery.h es_job_retry"
  esJobRetry
    :: Ptr (Ptr EsStore) -> Ptr EsBuf -> Ptr Word8 -> Ptr EsBuf -> IO CInt


foreign import capi safe "event_sorcery.h es_job_defer"
  esJobDefer
    :: Ptr (Ptr EsStore) -> Ptr EsBuf -> Ptr Word8 -> Ptr EsBuf -> IO CInt


foreign import capi safe "event_sorcery.h es_job_dead_letter"
  esJobDeadLetter
    :: Ptr (Ptr EsStore) -> Ptr EsBuf -> Ptr Word8 -> Ptr EsBuf -> IO CInt


foreign import capi safe "event_sorcery.h es_close"
  esClose :: Ptr (Ptr EsStore) -> IO CInt


foreign import capi unsafe "event_sorcery.h es_buf_free"
  esBufFree :: Ptr EsBuf -> IO ()
