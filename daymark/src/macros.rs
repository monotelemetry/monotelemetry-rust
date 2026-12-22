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
    (($pending:ident) [$(($arg:ident $expr:expr))*] { $($key:literal $value:tt)* }) => {
        match ($(&($expr),)*) {
            ($($arg,)*) => $pending.emit($crate::Fields(&[
                $(($key, $crate::__record!(@value $value))),*
            ])),
        }
    };
}

#[macro_export]
macro_rules! event {
    ($name:expr $(, $($fields:tt)*)?) => {{
        if let ::core::option::Option::Some(ctx) = $crate::Context::current_if_enabled() {
            let name = $crate::EventName::Static($name);
            if let ::core::option::Option::Some(pending) = ctx.prepare(name) {
                $crate::__private::__fields!(($crate::__record!) (pending) $($($fields)*)?);
            }
        }
    }};
}
