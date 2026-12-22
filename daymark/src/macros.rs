#[doc(hidden)]
#[macro_export]
macro_rules! __record {
    (@value $value:ident) => {{
        use $crate::__private::ToValue as _;
        (&&$crate::__private::Wrap($value)).to_value()
    }};
    (@value { $($key:literal $value:tt)* }) => {
        $crate::Value::Object(&[$(($key, $crate::__record!(@value $value))),*])
    };
    (@value [ $($value:tt)* ]) => {
        $crate::Value::Array(&[$($crate::__record!(@value $value)),*])
    };
    (($ctx:ident $name:ident $level:ident) [$(($arg:ident $expr:expr))*] { $($key:literal $value:tt)* }) => {
        match ($(&($expr),)*) {
            ($($arg,)*) => $ctx.emit($name, $level, $crate::Fields(&[
                $(($key, $crate::__record!(@value $value))),*
            ])),
        }
    };
    ($level:expr, $name:expr $(, $($fields:tt)*)?) => {{
        let level = $level;
        if let ::core::option::Option::Some(ctx) = $crate::Context::current_if_enabled(level) {
            let name: &'static str = $name;
            $crate::__private::__fields!(($crate::__record!) (ctx name level) $($($fields)*)?);
        }
    }};
}

#[macro_export]
macro_rules! event {
    ($($tt:tt)*) => { $crate::__record!(::core::option::Option::None, $($tt)*) };
}

#[macro_export]
macro_rules! error {
    ($($tt:tt)*) => { $crate::__record!(::core::option::Option::Some($crate::Level::Error), $($tt)*) };
}

#[macro_export]
macro_rules! warn {
    ($($tt:tt)*) => { $crate::__record!(::core::option::Option::Some($crate::Level::Warn), $($tt)*) };
}

#[macro_export]
macro_rules! info {
    ($($tt:tt)*) => { $crate::__record!(::core::option::Option::Some($crate::Level::Info), $($tt)*) };
}

#[macro_export]
macro_rules! debug {
    ($($tt:tt)*) => { $crate::__record!(::core::option::Option::Some($crate::Level::Debug), $($tt)*) };
}
