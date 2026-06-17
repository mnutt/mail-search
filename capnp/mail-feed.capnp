@0xb8b5d5d74c9b6f01;

using Util = import "/sandstorm/util.capnp";
using Grain = import "/sandstorm/grain.capnp";

interface MailEventPort {
  deliver @0 (event :MailEvent) -> ();
}

interface PersistentMailEventPort extends(MailEventPort, Grain.AppPersistent) {}

interface MailFeed extends(Grain.AppPersistent) {
  addReceiver @0 (
    port :PersistentMailEventPort,
    request :SubscriptionRequest
  ) -> (
    handle :Util.Handle
  );
}

interface MailStore extends(Grain.AppPersistent) {
  getMessage @0 (messageKey :Text) -> (message :StoredMessage);
  getMessageBySequence @1 (sequence :UInt64) -> (message :StoredMessage);
  getAttachment @2 (attachmentId :Text) -> (blob :Util.Blob);
}

enum SubscriptionStart {
  fromNow @0;
  fromBeginning @1;
}

struct SubscriptionRequest {
  filter @0 :SubscriptionFilter;
  start @1 :SubscriptionStart;
  payload @2 :DeliveryPayload = fullMessage;
}

struct SubscriptionFilter {
  toContains @0 :Text;
  fromContains @1 :Text;
  subjectContains @2 :Text;
  includeAttachments @3 :Bool;
}

enum DeliveryPayload {
  eventOnly @0;
  metadataAndText @1;
  fullMessage @2;
}

struct MailEvent {
  payload @0 :DeliveryPayload;
  metadata @1 :MessageMetadata;
  text @2 :Text;
  html @3 :Text;
  attachments @4 :List(AttachmentMetadata);
}

struct StoredMessage {
  metadata @0 :MessageMetadata;
  text @1 :Text;
  html @2 :Text;
  attachments @3 :List(AttachmentMetadata);
}

struct MessageMetadata {
  sequence @0 :UInt64;
  messageKey @1 :Text;
  dedupeKey @2 :Text;
  messageId @3 :Text;
  subject @4 :Text;
  from @5 :List(StoredEmailAddress);
  to @6 :List(StoredEmailAddress);
  cc @7 :List(StoredEmailAddress);
  bcc @8 :List(StoredEmailAddress);
  replyTo @9 :List(StoredEmailAddress);
  receivedAt @10 :Text;
  attachmentCount @11 :UInt32;
}

struct StoredEmailAddress {
  name @0 :Text;
  address @1 :Text;
}

struct AttachmentMetadata {
  id @0 :Text;
  index @1 :UInt32;
  filename @2 :Text;
  contentType @3 :Text;
  contentId @4 :Text;
  size @5 :UInt64;
  checksum @6 :Text;
}
