package app;


import io.jooby.Jooby;
import io.jooby.Server;
import io.jooby.output.OutputFactory;
import io.jooby.output.OutputOptions;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Executors;

public class NullServer extends Server.Base
{
	private List<Jooby> m_applications;

	@Override
	public String getName()
	{
		return "NullServer";
	}

	@Override
	public OutputFactory getOutputFactory()
	{
		return OutputFactory.create(new OutputOptions());
	}

	@Override
	public Server start(Jooby... application)
	{
		m_applications = Arrays.asList(application);
		addShutdownHook();
		fireStart(m_applications, Executors.newSingleThreadExecutor());
		fireReady(m_applications);
		return this;
	}

	@Override
	public Server stop()
	{
		fireStop(m_applications);
		return this;
	}
}
