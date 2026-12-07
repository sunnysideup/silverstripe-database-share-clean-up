# Breaking changes: 5 -> main

Compared: `5` (4b3a36f) -> `main` (374b7f2), generated 2026-12-07.

## Summary

The `main` branch targets Silverstripe 6 only (`silverstripe/recipe-core ^6.0`). The `CleanUp` build task was rewritten for the Silverstripe 6 BuildTask API (Symfony console input/output), which changes how it is configured and run.

## Breaking changes

### PHP

- `Sunnysideup\DatabaseShareCleanUp\CleanUp::run($request)` is removed and replaced by `protected function execute(InputInterface $input, PolyOutput $output): int`. Code that called or overrode `run()` must be changed to `execute()` (or invoked via the task runner / `sake`).
- `CleanUp::$enabled` (protected property) is replaced by the config static `private static bool $is_enabled`. Subclasses or YAML that set `enabled` must use `is_enabled`.
- `CleanUp::$description` is now `protected static string $description` (was a non-static property). Subclasses overriding it as an instance property will break.
- `CleanUp::$title` is now typed `protected string`. Subclass overrides must declare the same type.
- Config `CleanUp.segment` is replaced by `protected static string $commandName`. The URL segment/command name is still `database-share-clean-up`, but any config or code that set `segment` must use `commandName`.
- `CleanUp::mayRunForReal(HTTPRequest $request)` now has the signature `mayRunForReal(InputInterface $input, PolyOutput $output)`. Overrides must be updated. The token is now read via `$input->getOption('cleanuptoken')`.
- `CleanUp::createForm()` is renamed to `createFormInner(PolyOutput $output)`, and `createTable()` to `createTableInner(PolyOutput $output)`. `createReport()` now requires a `PolyOutput $output` parameter. Overrides or callers must be updated. These methods now write to `$output` instead of using `echo`.
- New public method `CleanUp::getOptions()` defines the task's CLI options (`--anonymise`, `--keepadmins`, `--removeobsolete`, `--removeoldversions`, `--removerows`, `--emptyfields`, `--selectedtables`, `--selectedtablelist`, `--debug`, `--forreal`, `--cleanuptoken`). Any option not defined here is no longer accepted.
- Output behaviour changed: the task no longer uses `FlushNowImplementor` or raw `echo`. It writes through `PolyOutput`, so CLI output is plain text and differs from before.
- `DatabaseActions` (unconfirmed impact): the admin-group filter was rewritten as `filter(['Groups.Code' => $groupCodes])`, and the check for which fields are shared between versioned and non-versioned tables was changed from `!(A && B)` to `!A || !B`. The two forms are logically equivalent, so behaviour should not change.

### Configuration

- Task options are now passed as console options, for example `--forreal` and `--selectedtablelist=a --selectedtablelist=b`. The array-style `selectedtablelist[]=...` query parameter is now handled via a Symfony array option. Scripts and URLs that relied on the old `$request->getVar()` handling may need updating.
- Config key `enabled` is now `is_enabled`, and `segment` is now `commandName` (see PHP).

### Composer

- `silverstripe/recipe-core` changed from `^4.0 || ^5.0` to `^6.0`. Silverstripe 4 and 5 sites can no longer install this branch. Upgrade to Silverstripe 6 first.
- `sunnysideup/flush` changed from `5.x-dev` to `dev-main`. The module no longer uses `FlushNowImplementor` in `CleanUp`. The requirement still needs a `dev-main`-compatible stability setting.
