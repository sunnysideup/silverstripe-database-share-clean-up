# Silverstripe Database Share Clean Up
[![Build Status](https://travis-ci.org/sunnysideup/silverstripe-database-share-clean-up.svg?branch=master)](https://travis-ci.org/sunnysideup/silverstripe-database-share-clean-up)
[![Scrutinizer Code Quality](https://scrutinizer-ci.com/g/sunnysideup/silverstripe-database-share-clean-up/badges/quality-score.png?b=master)](https://scrutinizer-ci.com/g/sunnysideup/silverstripe-database-share-clean-up/?branch=master)
[![codecov.io](https://codecov.io/github/sunnysideup/silverstripe-database-share-clean-up/coverage.svg?branch=master)](https://codecov.io/github/sunnysideup/silverstripe-database-share-clean-up?branch=master)

[![Latest Stable Version](https://poser.pugx.org/sunnysideup/database-share-clean-up/version)](https://packagist.org/packages/sunnysideup/database-share-clean-up)
[![License](https://poser.pugx.org/sunnysideup/database-share-clean-up/license)](https://packagist.org/packages/sunnysideup/database-share-clean-up)
[![Monthly Downloads](https://poser.pugx.org/sunnysideup/database-share-clean-up/d/monthly)](https://packagist.org/packages/sunnysideup/database-share-clean-up)


## TL;DR

### how it works

1. browse to `/dev/tasks/database-share-clean-up` (using command line or browser)

2. choose what to do (anonymise, remove versions, remove obsolete tables, empty large fields, remove old rows)
   and hit the button. By default nothing is changed (dry run); tick "do it for real?" to apply.

   - delete any rows (records) in tables listed in `CleanUp::$tables_to_be_cleaned`
   - remove content from any fields in `CleanUp::$fields_to_be_cleaned`

   These values can be set with yml.

3. anonymise will look at any table / field that may be sensitive (e.g. any Email field) and replace the data.
   See `Anonymiser` for the config options, in particular:

   - `fields_to_anonymise`: field name => anonymise method
   - `also_remove_table_field_combos`: `Table.Field: Method` (use `Text` for free text)
   - `keep_table_field_combos` and `tables_to_keep`: what not to anonymise
   - `tables_to_remove`: tables to truncate

   Tick "keep admins" to leave administrators (members with the `ADMIN` permission
   or in the `administrators` group) untouched. See `DatabaseActions::$admin_permission_codes`
   and `$admin_group_codes`.

### "for real" mode

- never on a live site
- on the command line: always (on non-live sites)
- in the browser: only in dev mode, and only by submitting the form (it includes a token),
  not by following a link.

### Configuration

See `_config/database-share-clean-up.yml.example` for ALL options with explanations.
Copy the parts you need to your `app/_config` folder (as a `.yml` file) and adjust.

The most common ones:

```yml
Sunnysideup\DatabaseShareCleanUp\Api\Anonymiser:
  # anonymise extra fields: Table.Field: Method (use Text for free text)
  also_remove_table_field_combos:
    OrderEmailRecord.To: Email
    OrderEmailRecord.Subject: Text
  # do not anonymise these
  keep_table_field_combos:
    - EcommerceDBConfig.ShopPhysicalAddress
  tables_to_keep:
    - StorePage
```

After a run, the task lists the fields that look sensitive but were not anonymised,
including a yml snippet you can paste into your config.

Anonymised values are short on purpose (and cut to the field length) so the database does not bloat.

Options on the form (or as url / command line variables): `anonymise`, `keepadmins`,
`removeoldversions`, `removeobsolete`, `emptyfields`, `removerows`, `selectedtables`, `debug`, `forreal`.
"For real" can run on the command line (non-live) or in the browser in dev mode (via the form only).


## Requirements



See [composer.json](composer.json) for details


### Suggested Modules



See [composer.json](composer.json) for details


## Installation


```
composer require sunnysideup/database-share-clean-up
```

### Configuration

See [TL;DR](#tldr) for how to use and configure this module,
and `_config/database-share-clean-up.yml.example` for all options.


## Contributing



We welcome any contributions. See [CONTRIBUTING.md](CONTRIBUTING.md) for more details.

## Paid assistance



You can pay us to create an improved / adapted version of this module for your own projects.  Please contact us if you like to find out more: [www.sunnysideup.co.nz](http://www.sunnysideup.co.nz).  For exmaple, we can write tests for this module.  

## Author



Sunny Side Up Ltd.


## Care to see more modules?

To find other modules, please visit [ssmods.com](http://ssmods.com/).
