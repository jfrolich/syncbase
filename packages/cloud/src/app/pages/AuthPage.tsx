import * as stylex from "@stylexjs/stylex";
import { Button, Card, CardBody, Field, FieldDescription, FieldError, FieldLabel, TextInput } from "@syncbase/ui";
import { color, shadow } from "@syncbase/ui/tokens.stylex";
import { ArrowUpRight, Eye, EyeOff } from "lucide-react";
import { useEffect, useState, type FormEvent } from "react";
import type { Account } from "../../shared/types.ts";
import { api, CloudApiError } from "../api.ts";
import { Brand, message, ui } from "../lib/common.tsx";

export function AuthPage({ onSuccess }: { onSuccess: (account: Account) => void }) {
  const [registrationEnabled, setRegistrationEnabled] = useState(false);
  const [register, setRegister] = useState(false);
  const [show, setShow] = useState(false);
  const [email, setEmail] = useState("");
  const [password, setPassword] = useState("");
  const [errors, setErrors] = useState<{ email?: string; password?: string }>({});
  const [busy, setBusy] = useState(false);
  useEffect(() => {
    let active = true;
    void api.platformAuthConfig().then(
      (cfg) => {
        if (active) setRegistrationEnabled(cfg.registrationEnabled);
      },
      () => {},
    );
    return () => {
      active = false;
    };
  }, []);
  const registering = registrationEnabled && register;
  async function submit(e: FormEvent<HTMLFormElement>) {
    e.preventDefault();
    const invalid = !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email.trim());
    setErrors({
      email: invalid ? "Enter a valid email address." : undefined,
      password: password.length < 8 ? "Use at least 8 characters." : undefined,
    });
    if (invalid || password.length < 8) return;
    setBusy(true);
    try {
      onSuccess((await (registering ? api.register : api.login)({ email: email.trim(), password })).account);
    } catch (e) {
      setErrors({
        password: e instanceof CloudApiError && e.status === 401 ? "Email or password is incorrect." : message(e),
      });
    } finally {
      setBusy(false);
    }
  }
  return (
    <div {...stylex.props(styles.screen)}>
      <header {...stylex.props(ui.row, ui.between, ui.inset, styles.header)}>
        <Brand />
        <a href="/integration.md" target="_blank" rel="noreferrer" {...stylex.props(ui.link, ui.row)}>
          Integration guide <ArrowUpRight size={14} />
        </a>
      </header>
      <main {...stylex.props(styles.center)}>
        <Card xstyle={styles.card}>
          <CardBody xstyle={styles.body}>
            <form {...stylex.props(ui.stack)} onSubmit={submit} noValidate>
              <h1 {...stylex.props(ui.title)}>{registering ? "Create your account" : "Sign in to Syncbase"}</h1>
              <Field invalid={!!errors.email}>
                <FieldLabel>Email</FieldLabel>
                <TextInput
                  type="email"
                  required
                  autoComplete="email"
                  placeholder="you@company.com"
                  value={email}
                  onChange={(e) => setEmail(e.target.value)}
                  xstyle={styles.input}
                />
                <FieldError match={!!errors.email}>{errors.email}</FieldError>
              </Field>
              <Field invalid={!!errors.password}>
                <FieldLabel>Password</FieldLabel>
                <div {...stylex.props(styles.password)}>
                  <TextInput
                    type={show ? "text" : "password"}
                    autoComplete={registering ? "new-password" : "current-password"}
                    required
                    minLength={8}
                    maxLength={1024}
                    value={password}
                    onChange={(e) => setPassword(e.target.value)}
                    xstyle={[styles.input, styles.reserve]}
                  />
                  <Button
                    type="button"
                    iconOnly
                    variant="ghost"
                    aria-label={show ? "Hide password" : "Show password"}
                    onClick={() => setShow(!show)}
                    xstyle={styles.eye}
                  >
                    {show ? <EyeOff size={15} /> : <Eye size={15} />}
                  </Button>
                </div>
                {registering && !errors.password && <FieldDescription>At least 8 characters</FieldDescription>}
                <FieldError match={!!errors.password}>{errors.password}</FieldError>
              </Field>
              <Button type="submit" variant="primary" size="lg" disabled={busy}>
                {busy ? "Please wait…" : registering ? "Create account" : "Sign in"}
              </Button>
              {registrationEnabled ? (
                <div {...stylex.props(ui.row, ui.muted, styles.switch)}>
                  {registering ? "Already have an account?" : "New to Syncbase?"}
                  <Button
                    type="button"
                    size="sm"
                    disabled={busy}
                    variant="ghost"
                    xstyle={ui.accent}
                    onClick={() => {
                      setRegister(!register);
                      setErrors({});
                      setShow(false);
                    }}
                  >
                    {registering ? "Sign in" : "Create account"}
                  </Button>
                </div>
              ) : (
                <div {...stylex.props(ui.row, ui.muted, styles.switch)}>
                  Public registration is currently closed.
                </div>
              )}
            </form>
          </CardBody>
        </Card>
      </main>
    </div>
  );
}
const styles = stylex.create({
  screen: {
    backgroundColor: color.canvas,
    color: color.text,
    minHeight: "100dvh",
    display: "flex",
    flexDirection: "column",
  },
  header: { padding: "16px 22px", backgroundColor: color.panel },
  center: { display: "grid", placeItems: "center", flexGrow: 1, padding: "32px 16px 10vh" },
  card: { width: "min(378px, 100%)", boxShadow: shadow.panel },
  body: { padding: 26 },
  input: { height: 36 },
  password: { position: "relative" },
  reserve: { paddingRight: 36 },
  eye: { position: "absolute", right: 4, top: 4 },
  switch: { justifyContent: "center", gap: 2 },
});
