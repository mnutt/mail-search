@0xb8b5d5d74c9b6f01;

using Email = import "/sandstorm/email.capnp";
using Util = import "/sandstorm/util.capnp";
using Grain = import "/sandstorm/grain.capnp";

interface PersistentEmailSendPort extends(Email.EmailSendPort, Grain.AppPersistent) {}

interface MailFeed extends(Grain.AppPersistent) {
  addReceiver @0 (
    port :PersistentEmailSendPort,
    filter :SubscriptionFilter
  ) -> (
    handle :Util.Handle
  );
}

struct SubscriptionFilter {
  toContains @0 :Text;
  fromContains @1 :Text;
  subjectContains @2 :Text;
  includeAttachments @3 :Bool;
}
