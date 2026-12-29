module DispatchWorkerSpec (spec) where

import Control.Exception (bracket)
import Data.ByteString qualified as ByteString
import Data.IORef (IORef, modifyIORef', newIORef, readIORef)
import Data.List.NonEmpty (NonEmpty ((:|)))
import Data.Text (Text)
import Event.Sorcery.Aggregate (
  DecodeCause (DecodeCause),
  Dispatches (..),
  Effect (..),
  EventSourced (..),
  EventVersion (EventVersion),
  SchemaVersion (SchemaVersion),
  dispatchIntentJob,
  dispatchJobId,
 )
import Event.Sorcery.Dispatch (
  DispatchEvent (..),
  DispatchOutcome,
  DispatchRefused,
  DispatchReplay,
  DispatchedJob (..),
  evolveDispatch,
  guardDispatch,
  settleDispatch,
  settledOutput,
 )
import Event.Sorcery.Dispatch.TestSupport (confirmedOutcome)
import Event.Sorcery.Dispatch.Worker (
  DeliveryPolicy,
  OriginDeliveryError (OriginUnavailable),
  OriginJob (..),
  deliveryPolicy,
  dispatchWorker,
  originPort,
  runDispatchJobOnce,
  storeOriginPort,
 )
import Event.Sorcery.Engine (
  OpenOptions (OpenOptions),
  Store,
  closeStore,
  openStore,
 )
import Event.Sorcery.Job (
  ClaimBudget (ClaimBudget),
  Job (..),
  JobDecodeError (JobDecodeError),
  JobId,
  JobInstant (JobInstant),
  JobKind (JobKind),
  LeaseDuration (LeaseDuration),
  PollLimit (PollLimit),
  WorkerId (WorkerId),
  mkJobId,
  pollJobs,
 )
import Event.Sorcery.Job.Execution (
  DurableJob (..),
  JobAttempt,
  JobOutcome (JobDone),
  Reconciliation (Reconciled),
 )
import Event.Sorcery.Job.Worker (
  AttemptLimit,
  JobRunResult (..),
  JobWorker,
  jobWorker,
  mkAttemptLimit,
 )
import Event.Sorcery.Store (
  executeCommand,
  loadEntity,
  mkStore,
 )
import Event.Sorcery.Stream (StreamKey, streamKey)
import Test.Hspec (Spec, expectationFailure, it, shouldBe)
import Prelude (
  Bool (False, True),
  Either (Left, Right),
  Eq,
  IO,
  Maybe (Just, Nothing),
  Show,
  error,
  fmap,
  otherwise,
  pure,
  ($),
  (<>),
  (==),
 )


newtype Account = Account (DispatchedJob ChargeCard)


data AccountId = AccountId


data AccountCommand
  = OpenAccount
  | StartCharge
  | SettleCharge (DispatchOutcome ChargeCard)


data AccountEvent
  = AccountOpened
  | ChargeChanged (DispatchEvent ChargeCard)


data AccountError
  = AccountAlreadyOpen
  | AccountNotOpen
  | ChargeRefused DispatchRefused
  deriving stock (Eq, Show)


data AccountReplayError
  = AccountReplayFailed DispatchReplay
  | AccountOpenedTwice
  deriving stock (Eq, Show)


data ChargeCard = ChargeCard
  deriving stock (Eq, Show)


instance Job ChargeCard where
  type JobType ChargeCard = "charge-card"
  type JobOutput ChargeCard = Text
  type JobError ChargeCard = Text


  encodeJob _ = ByteString.empty
  decodeJob bytes
    | bytes == ByteString.empty = Right ChargeCard
    | otherwise = Left (JobDecodeError "invalid charge job")


instance DurableJob ChargeCard where
  type JobInput ChargeCard = IORef [Text]


  renderJobError _ failure = failure


  submit _ calls _ = do
    modifyIORef' calls (<> ["submit"])
    pure (Right (JobDone "charged"))


  reconcile _ calls _ = do
    modifyIORef' calls (<> ["reconcile"])
    pure (Right (Reconciled "charged"))


instance OriginJob ChargeCard where
  type Origin ChargeCard = Account
  originKey _ = accountKey


instance Dispatches Account ChargeCard where
  injectDispatchIntent intent =
    ChargeChanged
      (Dispatched (dispatchJobId intent) (dispatchIntentJob intent))
  injectDispatchOutcome = SettleCharge


instance EventSourced Account where
  type EntityId Account = AccountId
  type Command Account = AccountCommand
  type Event Account = AccountEvent
  type CommandError Account = AccountError
  type ApplyError Account = AccountReplayError
  type Jobs Account = '[ChargeCard]


  aggregateType _ = "account"
  encodeEntityId AccountId = "account-1"
  eventType AccountOpened = "account-opened"
  eventType (ChargeChanged (Dispatched _ _)) = "charge-dispatched"
  eventType (ChargeChanged (ConfirmedEvent _)) = "charge-confirmed"
  eventType (ChargeChanged (FailedEvent _)) = "charge-failed"
  eventVersion _ = EventVersion "1"
  schemaVersion _ = SchemaVersion 1
  encodeEvent AccountOpened = ByteString.singleton 0
  encodeEvent (ChargeChanged (Dispatched _ _)) = ByteString.singleton 1
  encodeEvent (ChargeChanged (ConfirmedEvent _)) = ByteString.singleton 2
  encodeEvent (ChargeChanged (FailedEvent _)) = ByteString.singleton 3
  decodeEvent bytes = case ByteString.unpack bytes of
    [0] -> Right AccountOpened
    [1] -> Right (ChargeChanged (Dispatched jobIdentifier ChargeCard))
    [2] -> Right confirmedEvent
    _ -> Left (DecodeCause "invalid account event")
  encodeSnapshot _ = ByteString.empty
  decodeSnapshot _ = Right (Account Idle)
  originate AccountOpened = Right (Account Idle)
  originate _ = Left AccountOpenedTwice
  evolve _ AccountOpened = Left AccountOpenedTwice
  evolve (Account state) (ChargeChanged event) =
    case evolveDispatch state event of
      Left failure -> Left (AccountReplayFailed failure)
      Right next -> Right (Account next)
  initialize OpenAccount = Right (Events (AccountOpened :| []))
  initialize _ = Left AccountNotOpen
  transition _ OpenAccount = Left AccountAlreadyOpen
  transition (Account state) StartCharge =
    case guardDispatch state ChargeCard of
      Left failure -> Left (ChargeRefused failure)
      Right request -> Right (Dispatch request)
  transition (Account state) (SettleCharge outcome) =
    case settleDispatch state outcome of
      Left failure -> Left (ChargeRefused failure)
      Right [] -> Right Unchanged
      Right (event : remaining) ->
        Right (Events (ChargeChanged event :| fmap ChargeChanged remaining))


spec :: Spec
spec = do
  it "defers acknowledgement when the origin is unavailable" $ withEngine $ \engine -> do
    let originStore = mkStore engine (pure jobIdentifier)
        unavailable = originPort (\_ _ -> pure (Left (OriginUnavailable ())))
        due = pollJobs engine (JobKind "charge-card")
    calls <- newIORef []
    opened <- executeCommand originStore accountKey OpenAccount
    dispatched <- executeCommand originStore accountKey StartCharge
    fmap isIdle opened `shouldBe` Right True
    fmap isInFlight dispatched `shouldBe` Right True

    result <-
      runDispatchJobOnce
        (dispatchWorker (runner engine calls) unavailable policy)
        jobIdentifier
        now
    pending <- loadEntity originStore accountKey
    -- After the original lease expires but just before the deferred job is due.
    early <- due (JobInstant 89_999) (PollLimit 1)
    retry <- due later (PollLimit 1)
    recorded <- readIORef calls

    result `shouldBe` Right (JobDeferredUntil later)
    fmap (fmap isInFlight) pending `shouldBe` Right (Just True)
    early `shouldBe` Right []
    retry `shouldBe` Right [jobIdentifier]
    recorded `shouldBe` ["submit"]

  it "delivers a sealed dispatch verdict before acknowledging" $ withEngine $ \engine -> do
    let originStore = mkStore engine (pure jobIdentifier)
    calls <- newIORef []

    openedAccount <- executeCommand originStore accountKey OpenAccount
    dispatched <- executeCommand originStore accountKey StartCharge
    result <-
      runDispatchJobOnce
        ( dispatchWorker
            (runner engine calls)
            (storeOriginPort originStore)
            policy
        )
        jobIdentifier
        now
    settled <- loadEntity originStore accountKey
    recorded <- readIORef calls

    fmap isIdle openedAccount `shouldBe` Right True
    fmap isInFlight dispatched `shouldBe` Right True
    result `shouldBe` Right (JobSucceeded "charged")
    fmap (fmap settledOutputOf) settled `shouldBe` Right (Just "charged")
    recorded `shouldBe` ["submit"]


withEngine :: (Store -> IO ()) -> IO ()
withEngine run = do
  let release (Left _) = pure ()
      release (Right engine) = do
        closed <- closeStore engine
        closed `shouldBe` Right ()
  bracket (openStore (OpenOptions "sqlite::memory:" 5000 1 1)) release $ \case
    Left _ -> expectationFailure "failed to open the shared engine"
    Right engine -> run engine


runner
  :: Store
  -> IORef [Text]
  -> JobWorker ChargeCard
runner engine =
  jobWorker
    engine
    (WorkerId "dispatch-worker")
    (LeaseDuration 30_000)
    (ClaimBudget 50)
    attemptLimit
    retrySchedule


policy :: DeliveryPolicy failure
policy = deliveryPolicy deliveryRetryAt deliveryRetryAt (\_ _ -> pure ())


deliveryRetryAt :: JobInstant -> failure -> JobInstant
deliveryRetryAt _ _ = later


retrySchedule :: JobAttempt -> JobInstant
retrySchedule _ = later


attemptLimit :: AttemptLimit
attemptLimit = case mkAttemptLimit 3 of
  Just limit -> limit
  Nothing -> error "valid attempt limit was rejected"


confirmedEvent :: AccountEvent
confirmedEvent =
  case settleDispatch
    (InFlight jobIdentifier)
    (confirmedOutcome jobIdentifier "charged" 1) of
    Right [event] -> ChargeChanged event
    _ -> error "test verdict did not settle"


isIdle :: Account -> Bool
isIdle (Account Idle) = True
isIdle _ = False


isInFlight :: Account -> Bool
isInFlight (Account (InFlight _)) = True
isInFlight _ = False


settledOutputOf :: Account -> Text
settledOutputOf (Account (Confirmed settled)) = settledOutput settled
settledOutputOf _ = error "account charge was not confirmed"


accountKey :: StreamKey Account
accountKey = streamKey @Account AccountId


jobIdentifier :: JobId
jobIdentifier = case mkJobId "01ARZ3NDEKTSV4RRFFQ69G5FCA" of
  Just identifier -> identifier
  Nothing -> error "valid test job identifier was rejected"


now :: JobInstant
now = JobInstant 1_000


later :: JobInstant
later = JobInstant 90_000
