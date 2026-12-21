use std::{
    ffi::{OsStr, OsString},
    path::PathBuf,
};

use clap::{Arg, ArgAction, Command, CommandFactory, error::ErrorKind};

use crate::{
    Cli,
    i18n::{I18n, Language, Preference},
};

pub fn move_help_preferences(args: &mut Vec<OsString>) {
    let before_separator = args
        .iter()
        .position(|arg| arg == "--")
        .unwrap_or(args.len());
    let Some(help) = (1..before_separator).find(|&i| {
        args[i] == "help"
            && args[i + 1..before_separator]
                .iter()
                .any(|arg| preference_option(arg).is_some())
            && Cli::command()
                .try_get_matches_from(&args[..=i])
                .is_err_and(|error| error.kind() == ErrorKind::DisplayHelp)
    }) else {
        return;
    };

    // Clap's generated `help` treats everything after it as a subcommand path.
    // Move only display preferences to the enclosing command for normal validation.
    let mut tail = args.split_off(help).into_iter().peekable();
    let mut path = Vec::new();
    while let Some(arg) = tail.next() {
        if arg == "--" {
            path.push(arg);
            path.extend(tail);
            break;
        }
        if let Some((_, joined)) = preference_option(&arg) {
            let joined = joined.is_some();
            args.push(arg);
            if !joined && let Some(value) = tail.next_if(|value| is_separate_value(value)) {
                args.push(value);
            }
        } else {
            path.push(arg);
        }
    }
    args.extend(path);
}

fn preference_option(arg: &OsStr) -> Option<(&[u8], Option<&OsStr>)> {
    let bytes = arg.as_encoded_bytes();
    let mut parts = bytes.splitn(2, |byte| *byte == b'=');
    let name = parts.next()?;
    if !matches!(name, b"--lang" | b"--config") {
        return None;
    }
    let value = parts.next().map(|suffix| {
        // SAFETY: suffix comes from this OsStr and starts immediately after ASCII '='.
        unsafe { OsStr::from_encoded_bytes_unchecked(suffix) }
    });
    Some((name, value))
}

fn is_separate_value(value: &OsStr) -> bool {
    value == "-" || !value.as_encoded_bytes().starts_with(b"-")
}

pub fn preferences(args: &[OsString]) -> (Option<Preference>, Option<PathBuf>) {
    let mut args = args.iter().skip(1).peekable();
    let mut lang = None;
    let mut config = None;
    while let Some(arg) = args.next() {
        if arg == "--" {
            break;
        }
        let Some((name, joined)) = preference_option(arg) else {
            continue;
        };
        let value = joined.or_else(|| {
            args.next_if(|value| is_separate_value(value))
                .map(OsString::as_os_str)
        });
        if name == b"--lang" {
            // Nested help may exit before Clap validates global options.
            if let Some(value) = value {
                let parsed = value.to_str().ok_or("expected UTF-8").and_then(str::parse);
                lang = Some(parsed.unwrap_or_else(|message| {
                    Cli::command()
                        .error(
                            ErrorKind::InvalidValue,
                            format!("invalid --lang: {message}"),
                        )
                        .exit()
                }));
            }
        } else {
            config = value.map(PathBuf::from);
        }
    }
    (lang, config)
}

pub fn command(i18n: I18n) -> Command {
    let command = describe_command(Cli::command(), &[], i18n);
    describe_automatic_help(command, i18n)
}

fn help_layout(command: Command, i18n: I18n) -> Command {
    command
        .subcommand_help_heading(i18n.text("help.heading.commands"))
        .help_template(format!(
            "{{before-help}}{{about-with-newline}}\n{}: {{usage}}\n\n{{all-args}}{{after-help}}",
            i18n.text("help.heading.usage"),
        ))
}

fn with_argument_heading(arg: Arg, i18n: I18n) -> Arg {
    let key = if arg.get_short().is_none() && arg.get_long().is_none() {
        "help.heading.arguments"
    } else {
        "help.heading.options"
    };
    arg.help_heading(i18n.text(key))
}

fn describe_argument(mut arg: Arg, path: &[&str], i18n: I18n) -> Arg {
    let mut help = i18n
        .text(&format!("{}.arg.{}", help_prefix(path), arg.get_id()))
        .to_owned();
    if i18n.language() == Language::En || !arg.get_action().takes_values() {
        return with_argument_heading(arg.help(help), i18n);
    }

    if !arg.is_hide_default_value_set() && !arg.get_default_values().is_empty() {
        let values = arg
            .get_default_values()
            .iter()
            .map(|value| value.to_string_lossy())
            .collect::<Vec<_>>()
            .join(", ");
        help.push_str(&i18n.format("help.argument.default_value", &[("values", &values)]));
        arg = arg.hide_default_value(true);
    }
    if !arg.is_hide_possible_values_set() {
        let values = arg.get_possible_values();
        let names: Vec<_> = values
            .iter()
            .filter(|value| !value.is_hide_set())
            .map(|value| value.get_name())
            .collect();
        if !names.is_empty() {
            help.push_str(&i18n.format(
                "help.argument.possible_values",
                &[("values", &names.join(", "))],
            ));
            arg = arg.hide_possible_values(true);
        }
    }
    with_argument_heading(arg.help(help), i18n)
}

fn describe_command(mut command: Command, path: &[&str], i18n: I18n) -> Command {
    command = help_layout(
        command.about(
            i18n.text(&format!("{}.about", help_prefix(path)))
                .to_owned(),
        ),
        i18n,
    )
    .mut_args(|arg| describe_argument(arg, path, i18n))
    .disable_help_flag(true)
    .arg(with_argument_heading(
        Arg::new("help")
            .short('h')
            .long("help")
            .action(ArgAction::Help)
            .help(i18n.text("help.flag.help")),
        i18n,
    ));
    if command.get_version().is_some() {
        command = command
            .disable_version_flag(true)
            .arg(with_argument_heading(
                Arg::new("version")
                    .short('V')
                    .long("version")
                    .action(ArgAction::Version)
                    .help(i18n.text("help.flag.version")),
                i18n,
            ));
    }
    command.mut_subcommands(|subcommand| {
        let name = subcommand.get_name().to_owned();
        let mut path = path.to_vec();
        path.push(&name);
        describe_command(subcommand, &path, i18n)
    })
}

fn describe_automatic_help(mut command: Command, i18n: I18n) -> Command {
    if !command.has_subcommands() {
        return command;
    }
    // Let Clap install its normal generated help subcommand before editing its labels.
    // The nonrecursive help builder preserves Clap's positional COMMAND list.
    let _ = command.render_help();
    command.mut_subcommands(|subcommand| {
        if subcommand.get_name() == "help" {
            help_layout(subcommand.about(i18n.text("help.command.help")), i18n)
                .mut_arg("subcommand", |arg| {
                    with_argument_heading(arg.help(i18n.text("help.argument.subcommand")), i18n)
                })
        } else {
            describe_automatic_help(subcommand, i18n)
        }
    })
}

fn help_prefix(path: &[&str]) -> String {
    if path.is_empty() {
        "help.root".into()
    } else {
        format!("help.{}", path.join(".").replace('-', "_"))
    }
}

#[cfg(unix)]
#[test]
fn preferences_preserve_non_utf8_config_paths_in_both_argument_forms() {
    use std::os::unix::ffi::OsStrExt as _;

    // Exercise argument parsing without requiring the filesystem to accept this name.
    let filename = OsStr::from_bytes(b"lang-\xff.toml");
    let mut joined = OsString::from("--config=");
    joined.push(filename);

    for config_args in [
        vec![OsString::from("--config"), filename.into()],
        vec![joined],
    ] {
        let mut args = vec![OsString::from("bkmsd")];
        args.extend(config_args);
        args.extend(["status", "--help"].map(OsString::from));
        let (_, config) = preferences(&args);
        assert_eq!(config, Some(PathBuf::from(filename)));
    }
}

#[test]
fn both_catalogs_cover_the_entire_command_tree() {
    // describe_command visits every declared argument and subcommand.
    // I18n::text asserts that each key exists in test builds.
    for language in [Language::En, Language::Zh] {
        command(I18n::new(language)).debug_assert();
    }
}
