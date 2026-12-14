import type { Bindings } from "../alchemy.run.ts";
import type { Account, OpenAI, Host, Intercept, Key, Thread, User } from "./index.ts";

declare global {
  namespace Cloudflare {
    interface GlobalProps {
      mainModule: {
        Account: typeof Account;
        OpenAI: typeof OpenAI;
        Host: typeof Host;
        Intercept: typeof Intercept;
        Key: typeof Key;
        Thread: typeof Thread;
        User: typeof User;
      };
      durableNamespaces: keyof GlobalProps["mainModule"] & keyof Env;
    }
    interface Env extends Bindings {
      OWNER_KEY_HASH?: string;
      OLO_OWNER_KEY?: string;
    }
  }
}
